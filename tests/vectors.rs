//! Sets of vectors: what commands answer, and that a search in any branch finds what comparing
//! everything finds.

mod client;

use std::collections::{BTreeMap, HashMap};
use std::ops::Bound;
use std::sync::atomic::AtomicBool;
use std::time::{Duration, Instant};

use client::{Server, ADMIN};
use rand::{rngs::StdRng, seq::SliceRandom, Rng, SeedableRng};
use tortoise_datastore::{
    AccessControl, Attributes, Branch, BranchName, Definition, Distance, Edit, Element, Filter,
    LsmEngine, Mentions, Nearest, OnConflict, Options, PageLimit, ReservedKey, SetName, Shape,
    Update, Vector, VectorSet, Words,
};

#[tokio::test]
async fn commands_answer_like_those_of_redis() {
    let server = Server::start(None).await;
    let mut client = server.connect().await;
    let one = &["VADD", "s", "VALUES", "2", "1", "0", "one"][..];
    client.expect(one, "1").await;
    client.expect(one, "0").await;
    let two = &["VADD", "s", "VALUES", "2", "0", "3", "two", "SETATTR"][..];
    let attributes = r#"{"year":1999,"tags":["a","b"]}"#;
    client.expect(&[two, &[attributes]].concat(), "1").await;
    // Attributes stay if the vector is replaced without any.
    client.expect(&two[..7], "0").await;
    client.expect(&["VGETATTR", "s", "two"], attributes).await;
    client.expect(&["VGETATTR", "s", "one"], "nil").await;
    client.expect(&["VEMB", "s", "two"], "[0 3]").await;
    let half = ["VADD", "s", "FP32", "\0\0\0?\0\0\0?", "half", "NOQUANT"];
    client.expect(&half, "1").await;
    client.expect(&["VEMB", "s", "half"], "[0.5 0.5]").await;

    let near = &["VSIM", "s", "VALUES", "2", "2", "0"][..];
    client.expect(near, "[one half two]").await;
    client
        .expect(&["VSIM", "s", "ELE", "two", "COUNT", "2"], "[two half]")
        .await;
    let scored = &[near, &["WITHSCORES", "COUNT", "1"]].concat()[..];
    client.expect(scored, "[one 1]").await;
    let filtered = &[near, &["FILTER", ".year > 1990 and 'b' in .tags"]].concat()[..];
    client.expect(filtered, "[two]").await;
    client
        .expect(&[near, &["EPSILON", "0.4"]].concat(), "[one half]")
        .await;
    // What only tunes the index of Redis changes nothing.
    let tuned = ["EF", "9", "FILTER-EF", "9", "TRUTH", "NOTHREAD"];
    client
        .expect(&[near, &tuned].concat(), "[one half two]")
        .await;

    client.expect(&["VCARD", "s"], "3").await;
    client.expect(&["VDIM", "s"], "2").await;
    let info = "[quant-type f32 distance-metric cosine vector-dim 2 size 3]";
    client.expect(&["VINFO", "s"], info).await;
    client.expect(&["VISMEMBER", "s", "two"], "1").await;
    client
        .expect(&["VRANGE", "s", "-", "+"], "[half one two]")
        .await;
    client
        .expect(&["VRANGE", "s", "(half", "[two", "1"], "[one]")
        .await;
    client
        .expect(&["VSETATTR", "s", "one", r#"{"year":1}"#], "1")
        .await;
    client.expect(&["VSETATTR", "s", "one", ""], "1").await;
    client.expect(&["VGETATTR", "s", "one"], "nil").await;
    client.expect(&["VSETATTR", "s", "none", "{}"], "0").await;
    client.expect(&["VREM", "s", "one"], "1").await;
    client.expect(&["VREM", "s", "one"], "0").await;
    client.expect(near, "[half two]").await;

    for (parts, answer) in [
        (&["VCARD", "no"][..], "0"),
        (&["VSIM", "no", "ELE", "a"], "[]"),
        (&["VRANGE", "no", "-", "+"], "[]"),
        (&["VINFO", "no"], "nil"),
        (&["VEMB", "no", "a"], "nil"),
        (&["VREM", "no", "a"], "0"),
        (&["VISMEMBER", "no", "a"], "0"),
        (&["VDIM", "no"], "-ERR key does not exist"),
        (&["VSIM", "s", "ELE", "no"], "-ERR element not found in set"),
        (
            &["VSIM", "s", "VALUES", "1", "1"],
            "-ERR Vector dimension mismatch - got 1 but set has 2",
        ),
        (
            &["VADD", "s", "VALUES", "3", "1", "1", "1", "a"],
            "-ERR Vector dimension mismatch - got 3 but set has 2",
        ),
    ] {
        client.expect(parts, answer).await;
    }
    for parts in [
        &["VADD", "s", "VALUES", "2", "nan", "1", "a"][..],
        &["VADD", "s", "VALUES", "2", "1"],
        &["VADD", "s", "VALUES", "2", "1", "1", "a", "BIN"],
        &["VADD", "s", "VALUES", "2", "1", "1", "a", "SETATTR", "[]"],
        &["VADD", "s", "REDUCE", "1", "VALUES", "2", "1", "1", "a"],
        &["VADD", "", "VALUES", "1", "1", "a"],
        &["VADD", "a\0b", "VALUES", "1", "1", "a"],
        &["VADD", "s", "FP32", "abc", "a"],
        &["VSIM", "s", "ELE", "two", "COUNT", "0"],
        &["VSIM", "s", "ELE", "two", "COUNT", "1001"],
        &["VSIM", "s", "ELE", "two", "FILTER", ".a =="],
        &["VRANGE", "s", "a", "+"],
        &["VEMB", "s", "two", "RAW"],
        // Reserved for the vectors.
        &["SET", "\0a", "1"],
        &["GET", "\0ss"],
    ] {
        client.expect_error(parts, "ERR").await;
    }
    client.expect(&["VCARD", "s"], "2").await;

    assert!(client.call(&["HELLO", "3"]).await.starts_with('{'));
    client.expect(&["VISMEMBER", "s", "two"], "#t").await;
    client.expect(&["VEMB", "s", "half"], "[,0.5 ,0.5]").await;
    client
        .expect(&["VSIM", "s", "ELE", "two", "COUNT", "1"], "[two]")
        .await;
    let both = &["VSIM", "s", "ELE", "two", "COUNT", "1", "WITHSCORES"][..];
    client.expect(both, "{two ,1}").await;
    let both = &[both, &["WITHATTRIBS"]].concat()[..];
    client
        .expect(both, &format!("{{two [,1 {attributes}]}}"))
        .await;
}

/// docs/vectors.md describes this.
#[tokio::test(flavor = "multi_thread")]
async fn similar_vectors_can_be_kept_out() {
    let server = std::sync::Arc::new(Server::start(None).await);
    let add_all = |name: &'static str, server: std::sync::Arc<Server>| async move {
        let mut client = server.connect().await;
        for number in 1..20 {
            let number = number.to_string();
            let vector = ["VALUES", "2", &number, "1"];
            let search = [&["VSIM", "s"], &vector[..], &["EPSILON", "0.000000001"]].concat();
            let element = format!("{number}{name}");
            let add = [&["VADD", "s"], &vector[..], &[&element]].concat();
            loop {
                client.expect(&["WATCH", "guard"], "OK").await;
                if client.call(&search).await != "[]" {
                    client.expect(&["UNWATCH"], "OK").await;
                    break;
                }
                client.expect(&["MULTI"], "OK").await;
                client.expect(&add, "QUEUED").await;
                client.expect(&["SET", "guard", name], "QUEUED").await;
                if client.call(&["EXEC"]).await != "nil" {
                    break;
                }
            }
        }
    };
    let clients = ["a", "b", "c", "d"].map(|name| tokio::spawn(add_all(name, server.clone())));
    for client in clients {
        client.await.unwrap();
    }
    let mut client = server.connect().await;
    client.expect(&["VCARD", "s"], "19").await;
}

#[tokio::test]
async fn elements_are_found_by_words_and_vectors_together() {
    let server = Server::start(None).await;
    let mut client = server.connect().await;
    client
        .expect(&["VEC.SEARCH", "s", "TEXT", "t", "a"], "[]")
        .await;
    let house = r#"{"t":"The key of the house, the key of the car","kind":"home"}"#;
    for (element, x, y, attributes) in [
        ("cake", "1", "0", r#"{"t":"Bake a cake","kind":"food"}"#),
        (
            "reset",
            "0",
            "1",
            r#"{"t":"Reset the API key","kind":"work"}"#,
        ),
        (
            "rotate",
            "0.1",
            "1",
            r#"{"t":["Rotate credentials","each month"]}"#,
        ),
        ("keys", "1", "0.1", house),
        ("none", "-1", "0", ""),
    ] {
        let add = [
            "VADD", "s", "VALUES", "2", x, y, element, "SETATTR", attributes,
        ];
        client.expect(&add, "1").await;
    }
    fn search<'a>(options: &[&'a str]) -> Vec<&'a str> {
        [&["VEC.SEARCH", "s"], options].concat()
    }
    for (options, answer) in [
        (&["TEXT", "t", "KEY"][..], "[reset keys]"),
        (&["TEXT", "t", "the house"], "[keys reset]"),
        (&["text", "t", "month"], "[rotate]"),
        (&["TEXT", "t", "key", "COUNT", "1"], "[reset]"),
        (&["TEXT", "t", "key", "FILTER", ".kind == 'home'"], "[keys]"),
        (&["TEXT", "kind", "food"], "[cake]"),
        (&["TEXT", "t", "keys"], "[]"),
        (&["TEXT", "no", "key"], "[]"),
        // The vector alone puts `rotate` second, and the words alone don't find it.
        (
            &["TEXT", "t", "key", "VALUES", "2", "0", "1", "COUNT", "3"],
            "[reset keys rotate]",
        ),
        (
            &["ELE", "rotate", "TEXT", "t", "house", "COUNT", "2"],
            "[keys rotate]",
        ),
    ] {
        client.expect(&search(options), answer).await;
    }
    // One of three texts has the word, and all have one word.
    let score = (1.0f64 + 2.5 / 1.5).ln();
    let scored = search(&["TEXT", "kind", "food", "WITHSCORES"]);
    client.expect(&scored, &format!("[cake {score}]")).await;
    let with_attributes = search(&["TEXT", "t", "house", "WITHATTRIBS"]);
    let expected = format!("[keys {house}]");
    client.expect(&with_attributes, &expected).await;
    let vector = ["VALUES", "2", "1", "0", "COUNT", "1"];
    let both = [&scored[..], &vector].concat();
    let expected = format!("[cake {}]", 1.0 / 61.0 + 1.0 / 61.0);
    client.expect(&both, &expected).await;

    for options in [
        &[][..],
        &["VALUES", "2", "1", "0"],
        &["TEXT", "t"],
        &["TEXT", "t", "?!"],
        &["TEXT", "t", "key", "COUNT", "0"],
        &["TEXT", "t", "key", "COUNT", "1001"],
        &["TEXT", "t", "key", "FILTER", ".a =="],
        &["TEXT", "t", "key", "VALUES", "1", "1"],
        &["TEXT", "t", "key", "ELE", "missing"],
        &["TEXT", "t", "key", "EPSILON", "1"],
    ] {
        client.expect_error(&search(options), "ERR").await;
    }

    // Each branch finds what it has.
    client.expect(&["BRANCH.CREATE", "b"], "OK").await;
    client.expect(&["VREM", "s", "reset"], "1").await;
    let key = search(&["TEXT", "t", "key"]);
    client.expect(&key, "[keys]").await;
    client.expect(&["BRANCH.USE", "b"], "OK").await;
    client.expect(&key, "[reset keys]").await;
}

#[tokio::test]
async fn sets_can_compare_by_dot_product_and_distance() {
    let server = Server::start(None).await;
    let mut a = server.connect().await;
    a.expect(&["VEC.CREATE", "e", "2", "DISTANCE", "euclidean"], "1")
        .await;
    a.expect(&["VEC.CREATE", "e", "2", "DISTANCE", "EUCLIDEAN"], "0")
        .await;
    let info = "[quant-type f32 distance-metric euclidean vector-dim 2 size 0]";
    a.expect(&["VINFO", "e"], info).await;
    a.expect(&["VSIM", "e", "VALUES", "2", "0", "0"], "[]")
        .await;
    for other in [
        &["VEC.CREATE", "e", "2"][..],
        &["VEC.CREATE", "e", "3", "DISTANCE", "EUCLIDEAN"],
        &["VEC.CREATE", "new", "0"],
        &["VEC.CREATE", "new", "2", "DISTANCE", "L1"],
        &["VEC.CREATE", "new", "2", "DOT"],
    ] {
        a.send(&client::command(other)).await;
        let answer = a.read().await;
        assert!(answer.starts_with("-ERR"), "{other:?} {answer}");
    }
    a.expect(&["VEC.CREATE", "d", "2", "DISTANCE", "DOT"], "1")
        .await;
    a.expect(&["VEC.CREATE", "c", "2"], "1").await;
    for set in ["e", "d", "c"] {
        a.expect(&["VADD", set, "VALUES", "2", "3", "4", "long"], "1")
            .await;
        a.expect(&["VADD", set, "VALUES", "2", "1", "0", "short"], "1")
            .await;
    }
    let search = |set, x| ["VSIM", set, "VALUES", "2", x, "0", "WITHSCORES"];
    a.expect(&search("e", "0"), "[short 1 long 5]").await;
    a.expect(&search("d", "2"), "[long 6 short 2]").await;
    a.expect(&search("c", "2")[..6], "[short long]").await;
    let near = ["VSIM", "e", "VALUES", "2", "0", "0", "EPSILON", "4"];
    a.expect(&near, "[short]").await;
    let near = ["VSIM", "d", "VALUES", "2", "0", "0", "EPSILON", "4"];
    a.send(&client::command(&near)).await;
    let answer = a.read().await;
    assert!(answer.starts_with("-ERR EPSILON"), "{answer}");
}

#[tokio::test]
async fn vectors_have_branches_transactions_and_conflicts() {
    let server = Server::start(None).await;
    let mut main = server.connect().await;
    main.expect(&["VADD", "s", "VALUES", "1", "1", "a"], "1")
        .await;
    main.expect(&["BRANCH.CREATE", "b"], "OK").await;
    let mut b = server.connect().await;
    b.expect(&["BRANCH.USE", "b"], "OK").await;
    b.expect(&["VADD", "s", "VALUES", "1", "-1", "b"], "1")
        .await;
    b.expect(&["VSETATTR", "s", "a", "{}"], "1").await;
    b.expect(&["VSIM", "s", "VALUES", "1", "1"], "[a b]").await;
    main.expect(&["VSIM", "s", "VALUES", "1", "1"], "[a]").await;
    let one = String::from_utf8_lossy(&1f32.to_le_bytes()).into_owned();
    let changes = main.call(&["BRANCH.CHANGES", "b"]).await;
    assert!(changes.starts_with(&format!(
        "[nil [[[s a] [{one} nil] [{one} {{}}]] [[s b] nil ["
    )));

    let preview = main.call(&["BRANCH.MERGE", "b", "PREVIEW"]).await;
    assert_eq!(preview, changes.replacen('[', "[PREVIEW ", 1));

    // The page can end between two vectors.
    let page = main.call(&["BRANCH.CHANGES", "b", "LIMIT", "1"]).await;
    let next = page[1..].split(' ').next().unwrap();
    let rest = main.call(&["BRANCH.CHANGES", "b", "START", next]).await;
    assert!(rest.starts_with("[nil [[[s b] nil ["), "{rest}");

    main.expect(&["VADD", "s", "VALUES", "1", "2", "a"], "0")
        .await;
    let conflicts = main.call(&["BRANCH.MERGE", "b"]).await;
    assert!(
        conflicts.starts_with("[CONFLICTS 1 [[[s a] ["),
        "{conflicts}"
    );
    let merge = ["BRANCH.MERGE", "b", "ONCONFLICT", "BRANCH"];
    main.expect(&merge, "[MERGED 2]").await;
    main.expect(&["VRANGE", "s", "-", "+"], "[a b]").await;
    main.expect(&["VGETATTR", "s", "a"], "{}").await;

    main.expect(&["MULTI"], "OK").await;
    main.expect(&["SET", "text/c", "text"], "QUEUED").await;
    main.expect(&["VADD", "s", "VALUES", "1", "1", "c"], "QUEUED")
        .await;
    main.expect(&["VADD", "s", "VALUES", "1", "1", "c"], "QUEUED")
        .await;
    main.expect(&["VREM", "s", "b"], "QUEUED").await;
    main.expect_error(&["VSIM", "s", "ELE", "a"], "ERR").await;
    main.expect_error(&["EXEC"], "EXECABORT").await;
    main.expect(&["MULTI"], "OK").await;
    main.expect(&["VADD", "s", "VALUES", "1", "1", "c"], "QUEUED")
        .await;
    main.expect(&["VREM", "s", "c"], "QUEUED").await;
    main.expect(&["VREM", "s", "b"], "QUEUED").await;
    main.expect(&["EXEC"], "[1 1 1]").await;
    main.expect(&["VRANGE", "s", "-", "+"], "[a]").await;
    // The others in a pipeline still work if one fails, and see each other.
    let pipeline = [
        &["VADD", "p", "VALUES", "1", "1", "a"][..],
        &["VADD", "p", "VALUES", "2", "1", "1", "b"],
        &["SET", "k", "v"],
        &["VREM", "p", "a"],
        &["VADD", "p", "VALUES", "1", "1", "c"],
    ];
    main.send(&pipeline.map(client::command).concat()).await;
    assert_eq!(main.read().await, "1");
    assert!(main.read().await.starts_with("-ERR Vector dimension"));
    for answer in ["OK", "1", "1"] {
        assert_eq!(main.read().await, answer);
    }
    main.expect(&["VRANGE", "p", "-", "+"], "[c]").await;
    // Only those who look for them see how vectors are stored.
    main.expect(&["DEL", "k"], "1").await;
    main.expect(&["KV.SCAN"], "[nil []]").await;
    let reserved = main.call(&["KV.SCAN", "PREFIX", "\0"]).await;
    assert!(reserved.contains("\0ss {\"generation\":1"), "{reserved}");
}

#[tokio::test]
async fn a_dropped_set_never_comes_back() {
    let server = Server::start(Some(ADMIN)).await;
    let mut main = server.log_in(&[ADMIN]).await;
    // More than what is deleted at once.
    let adds: Vec<_> = (0..1500)
        .map(|i| client::command(&["VADD", "s", "VALUES", "1", "1", &format!("{i:04}")]))
        .collect();
    main.send(&adds.concat()).await;
    for _ in &adds {
        assert_eq!(main.read().await, "1");
    }
    main.expect_error(&["VRANGE", "s", "-", "+"], "ERR").await;
    main.expect(&["BRANCH.CREATE", "b"], "OK").await;
    main.expect(&["VADD", "s", "VALUES", "1", "1", "late"], "1")
        .await;
    let mut b = server.log_in(&["b", ADMIN]).await;
    b.expect(&["VEC.LIST"], "[nil [s]]").await;
    b.expect(&["VEC.DROP", "s"], "1").await;
    b.expect(&["VEC.DROP", "s"], "0").await;
    b.expect(&["VEC.LIST"], "[nil []]").await;
    b.expect(&["VCARD", "s"], "0").await;
    b.expect(&["KV.SCAN", "PREFIX", "\0v"], "[nil []]").await;
    main.expect(&["VCARD", "s"], "1501").await;

    // The parent added one that the branch didn't know about. It is not in the next set.
    let answer = main.call(&["BRANCH.MERGE", "b"]).await;
    assert_eq!(answer, "[MERGED 1501]");
    main.expect(&["VCARD", "s"], "0").await;
    main.expect(&["VADD", "s", "VALUES", "2", "1", "1", "new"], "1")
        .await;
    main.expect(&["VRANGE", "s", "-", "+"], "[new]").await;
    main.expect(&["VSIM", "s", "ELE", "new"], "[new]").await;
    main.expect(&["VDIM", "s"], "2").await;
    // It is still there, and goes with the next set.
    let left = main.call(&["KV.SCAN", "PREFIX", "\0v"]).await;
    assert!(left.contains("late"), "{left}");
    main.expect(&["VEC.DROP", "s"], "1").await;
    main.expect(&["KV.SCAN", "PREFIX", "\0v"], "[nil []]").await;
}

/// A merge can bring back a set while its vectors are still being deleted. Then none of those that
/// it brings are deleted.
#[tokio::test]
async fn a_drop_deletes_nothing_from_a_set_that_a_merge_brings_back() {
    const VECTORS: usize = 450;
    let server = Server::start(None).await;
    let mut main = server.connect().await;
    let mut other = server.connect().await;
    let mut brought_back = 0;
    for round in 0..100 {
        let (set, branch) = (format!("s{round}"), format!("b{round}"));
        main.expect(&["BRANCH.CREATE", &branch], "OK").await;
        let mut b = server.connect().await;
        b.expect(&["BRANCH.USE", &branch], "OK").await;
        for (client, number) in [(&mut main, "1"), (&mut b, "2")] {
            let add = |i| {
                let name = format!("{i:04}");
                client::command(&["VADD", &set, "VALUES", "2", "1", number, &name])
            };
            client
                .send(&(0..VECTORS).map(add).collect::<Vec<_>>().concat())
                .await;
            for _ in 0..VECTORS {
                assert_eq!(client.read().await, "1");
            }
        }
        let merge = async {
            tokio::time::sleep(Duration::from_micros(round * 100)).await;
            let merge = ["BRANCH.MERGE", &branch, "ONCONFLICT", "BRANCH"];
            other.call(&merge).await
        };
        let drop = ["VEC.DROP", &set];
        let (dropped, merged) = tokio::join!(main.call(&drop), merge);
        assert_eq!(dropped, "1");
        assert!(merged.starts_with("[MERGED "), "{merged}");
        // Else the merge came first.
        if main.call(&["VDIM", &set]).await == "2" {
            brought_back += 1;
            main.expect(&["VCARD", &set], &VECTORS.to_string()).await;
            main.expect(&["VEMB", &set, "0000"], "[1 2]").await;
        }
    }
    assert!(brought_back > 0);
}

/// Both branches drop the set, and one makes it again. Its vector gets into the other one, but not
/// into the set that is made there.
#[tokio::test]
async fn sets_made_after_a_drop_in_two_branches_stay_apart() {
    for drops_again in [false, true] {
        let server = Server::start(None).await;
        let mut main = server.connect().await;
        let mut b = server.connect().await;
        let add = |element| ["VADD", "s", "VALUES", "1", "1", element];
        main.expect(&add("a"), "1").await;
        main.expect(&["BRANCH.CREATE", "b"], "OK").await;
        b.expect(&["BRANCH.USE", "b"], "OK").await;
        b.expect(&["VEC.DROP", "s"], "1").await;
        b.expect(&add("x"), "1").await;
        main.expect(&["VEC.DROP", "s"], "1").await;
        let merge = ["BRANCH.MERGE", "b", "ONCONFLICT", "PARENT"];
        main.expect(&merge, "[MERGED 1]").await;
        main.expect(&["VCARD", "s"], "0").await;
        if drops_again {
            main.expect(&["VEC.DROP", "s"], "0").await;
            main.expect(&["KV.SCAN", "PREFIX", "\0v"], "[nil []]").await;
        }
        main.expect(&add("y"), "1").await;
        main.expect(&["VRANGE", "s", "-", "+"], "[y]").await;
        main.expect(&["VSIM", "s", "VALUES", "1", "1"], "[y]").await;
    }
}

#[tokio::test]
async fn branches_that_make_the_same_set_can_be_merged() {
    let server = Server::start(None).await;
    let mut client = server.connect().await;
    for (branch, size) in [("a", "1"), ("b", "1"), ("c", "2")] {
        client
            .expect(&["BRANCH.CREATE", branch, "FROM", "main"], "OK")
            .await;
        client.expect(&["BRANCH.USE", branch], "OK").await;
        let numbers = &["1", "1"][..size.parse().unwrap()];
        let add = [&["VADD", "s", "VALUES", size][..], numbers, &[branch]].concat();
        client.expect(&add, "1").await;
    }
    client.expect(&["BRANCH.USE", "main"], "OK").await;
    client.expect(&["BRANCH.MERGE", "a"], "[MERGED 2]").await;
    client.expect(&["BRANCH.MERGE", "b"], "[MERGED 1]").await;
    client.expect(&["VRANGE", "s", "-", "+"], "[a b]").await;
    let conflict = "[CONFLICTS 1 [[[s] nil [distance-metric cosine vector-dim 2] \
                    [distance-metric cosine vector-dim 1] ";
    let answer = client.call(&["BRANCH.MERGE", "c"]).await;
    assert!(answer.starts_with(conflict), "{answer}");
    let merge = ["BRANCH.MERGE", "c", "ONCONFLICT", "PARENT"];
    client.expect(&merge, "[MERGED 1]").await;
    client.expect(&["VRANGE", "s", "-", "+"], "[a b]").await;
    client.expect(&["VCARD", "s"], "2").await;
}

/// The definition of a set is a JSON object too, but a mix of two would be neither.
#[tokio::test]
async fn sets_are_never_combined_by_field() {
    for (remakes_in_branch, command) in [
        (true, "BRANCH.MERGE"),
        (false, "BRANCH.MERGE"),
        (true, "BRANCH.REFRESH"),
        (false, "BRANCH.REFRESH"),
    ] {
        let server = Server::start(None).await;
        let mut main = server.connect().await;
        let mut b = server.connect().await;
        main.expect(&["VADD", "s", "VALUES", "1", "1", "old"], "1")
            .await;
        main.expect(&["BRANCH.CREATE", "b"], "OK").await;
        b.expect(&["BRANCH.USE", "b"], "OK").await;
        main.expect(&["VEC.DROP", "s"], "1").await;
        b.expect(&["VEC.DROP", "s"], "1").await;
        let (remade, side) = match remakes_in_branch {
            true => (&mut b, "BRANCH"),
            false => (&mut main, "PARENT"),
        };
        remade
            .expect(&["VADD", "s", "VALUES", "1", "1", "new"], "1")
            .await;
        let answer = main.call(&[command, "b", "FIELDS"]).await;
        assert!(answer.starts_with("[CONFLICTS 1 [[[s] "), "{answer}");
        let answer = main
            .call(&[command, "b", "FIELDS", "ONCONFLICT", side])
            .await;
        assert!(!answer.starts_with("[CONFLICTS"), "{answer}");
        let changed = match command {
            "BRANCH.MERGE" => &mut main,
            _ => &mut b,
        };
        changed.expect(&["VRANGE", "s", "-", "+"], "[new]").await;
        changed.expect(&["VCARD", "s"], "1").await;
    }
}

fn main_branch() -> BranchName {
    "main".parse().unwrap()
}

/// All elements, by reading them like any other records.
fn elements(branch: &Branch, set: &VectorSet) -> BTreeMap<String, Element> {
    let snapshot = branch.snapshot().unwrap();
    let mut found = BTreeMap::new();
    let mut start = Bound::Included(set.prefix());
    loop {
        let page = snapshot
            .scan_page(start, Bound::Unbounded, PageLimit::MAX)
            .unwrap();
        for record in page.items {
            match ReservedKey::parse(&record.key) {
                Some(ReservedKey::Vector { element, .. }) => {
                    let value = Element::from_value(&record.value.unwrap()).unwrap();
                    found.insert(element.to_string(), value);
                }
                _ => return found,
            }
        }
        match page.next {
            Some(next) => start = Bound::Included(next),
            None => return found,
        }
    }
}

const DISTANCES: [Distance; 3] = [Distance::Cosine, Distance::Dot, Distance::Euclidean];

fn cosine(a: &[f32], b: &[f32]) -> f64 {
    let dot = |a: &[f32], b: &[f32]| -> f64 {
        let products = a.iter().zip(b).map(|(a, b)| f64::from(*a) * f64::from(*b));
        products.sum()
    };
    let lengths = (dot(a, a) * dot(b, b)).sqrt();
    if lengths == 0.0 {
        return 0.0;
    }
    dot(a, b) / lengths
}

/// What a search has to find, written as simply as possible.
fn score(set: &VectorSet, a: &[f32], b: &[f32]) -> f64 {
    let pairs = || a.iter().zip(b).map(|(a, b)| (f64::from(*a), f64::from(*b)));
    match set.shape.distance {
        Distance::Cosine => cosine(a, b),
        Distance::Dot => pairs().map(|(a, b)| a * b).sum(),
        Distance::Euclidean => {
            let square: f64 = pairs().map(|(a, b)| (a - b).powi(2)).sum();
            -square.sqrt()
        }
    }
}

/// Only the cosine is rounded more than an f64 is.
fn is_close(set: &VectorSet, a: f64, b: f64) -> bool {
    let most = match set.shape.distance {
        Distance::Cosine => 1e-6,
        _ => 1e-12 * (1.0 + a.abs()),
    };
    (a - b).abs() <= most
}

fn check(branch: &Branch, set: &VectorSet, rng: &mut StdRng) {
    let all = elements(branch, set);
    let snapshot = branch.snapshot().unwrap();
    let never = AtomicBool::new(false);
    assert_eq!(
        snapshot.count_vectors(set, &never).unwrap(),
        all.len() as u64
    );
    let vector = random_vector(rng, set.shape.dimensions);
    let range = match set.shape.distance {
        Distance::Cosine => -1.0..1.0,
        Distance::Dot => -50.0..50.0,
        Distance::Euclidean => -60.0..0.0,
    };
    let least = [None, Some(rng.gen_range(range))].choose(rng).copied();
    let filter = [None, Some(".n >= 3")].choose(rng).copied().flatten();
    let query = Nearest {
        vector: vector.clone(),
        count: rng.gen_range(1..12),
        min_score: least.flatten(),
        filter: filter.map(|text| text.parse::<Filter>().unwrap()),
        with_attributes: rng.gen(),
    };
    let attributes = |element: &Element| element.attributes.clone().into_text();
    let mut expected: Vec<f64> = all
        .values()
        .filter(|element| filter.is_none() || number(element) >= 3)
        .map(|element| score(set, element.vector.numbers(), vector.numbers()))
        .filter(|score| query.min_score.is_none_or(|least| *score >= least))
        .collect();
    expected.sort_by(|a, b| b.total_cmp(a));
    expected.truncate(query.count);
    let hits = snapshot.nearest(set, &query, &never).unwrap();
    assert_eq!(hits.len(), expected.len(), "{query:?}");
    let mut seen = HashMap::new();
    for (hit, expected) in hits.iter().zip(expected) {
        assert!(is_close(set, hit.score, expected), "{hit:?} {expected}");
        let element = &all[&hit.element];
        let score = score(set, element.vector.numbers(), vector.numbers());
        assert!(is_close(set, hit.score, score), "{hit:?} {score}");
        let attributes = attributes(element).filter(|_| query.with_attributes);
        assert_eq!(hit.attributes, attributes.unwrap_or_default());
        assert!(seen.insert(&hit.element, ()).is_none());
    }
    let sorted = hits.windows(2).all(|pair| {
        pair[0].score > pair[1].score
            || (pair[0].score == pair[1].score && pair[0].element < pair[1].element)
    });
    assert!(sorted, "{hits:?}");

    let looked_for = *[
        &["red"][..],
        &["green", "blue"],
        &["red", "blue", "pink"],
        &["pink"],
    ]
    .choose(rng)
    .unwrap();
    let query = Mentions {
        words: Words::new(&looked_for.join(" ").to_uppercase()).unwrap(),
        field: "t".into(),
        count: rng.gen_range(1..12),
        filter: query.filter,
    };
    let elements = all.iter();
    let elements = elements.filter(|(_, element)| filter.is_none() || number(element) >= 3);
    let expected = fitting(elements, looked_for);
    let hits = snapshot.mentions(set, &query, &never).unwrap();
    assert_eq!(hits.len(), expected.len().min(query.count), "{query:?}");
    for (hit, (score, name)) in hits.iter().zip(&expected) {
        assert!((hit.score - score).abs() < 1e-9, "{hit:?} {score}");
        assert_eq!(hit.element, *name, "{query:?}");
    }
}

/// The number in the attributes of an element, or 0.
fn number(element: &Element) -> u64 {
    json(element)["n"].as_u64().unwrap_or(0)
}

fn json(element: &Element) -> serde_json::Value {
    let text = element.attributes.clone().into_text().unwrap_or_default();
    serde_json::from_str(&text).unwrap_or_default()
}

/// How well each element fits the words, by BM25, best first.
fn fitting<'a>(
    elements: impl Iterator<Item = (&'a String, &'a Element)>,
    looked_for: &[&str],
) -> Vec<(f64, String)> {
    let texts: Vec<(&String, Vec<String>)> = elements
        .filter_map(|(name, element)| {
            let text = json(element)["t"].as_str()?.to_lowercase();
            let words = text.split_whitespace().map(str::to_string);
            Some((name, words.collect()))
        })
        .collect();
    let average = texts.iter().map(|(_, text)| text.len()).sum::<usize>() as f64;
    let average = average / texts.len() as f64;
    let mut found = Vec::new();
    for (name, text) in &texts {
        let mut score = 0.0;
        for word in looked_for {
            let has = |text: &[String]| text.iter().filter(|w| w == word).count() as f64;
            let having = texts.iter().filter(|(_, text)| has(text) > 0.0).count() as f64;
            let weight = (1.0 + (texts.len() as f64 - having + 0.5) / (having + 0.5)).ln();
            let length = 1.0 - 0.75 + 0.75 * text.len() as f64 / average;
            score += weight * has(text) * (1.2 + 1.0) / (has(text) + 1.2 * length);
        }
        if score > 0.0 {
            found.push((score, name.to_string()));
        }
    }
    found.sort_by(|a, b| b.0.total_cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
    found
}

fn random_vector(rng: &mut StdRng, dimensions: usize) -> Vector {
    // Of very different lengths, and sometimes none.
    let scale = [0.0, 0.01, 1.0, 1.0, 1.0, 20.0].choose(rng).unwrap();
    let numbers = (0..dimensions).map(|_| scale * rng.gen_range(-3.0..3.0));
    Vector::new(numbers.collect()).unwrap()
}

async fn random_changes(
    seed: u64,
    distance: Distance,
    dimensions: usize,
    max_vector_bytes: usize,
    max_recent_memory: u64,
) {
    let mut rng = StdRng::seed_from_u64(seed);
    let options = Options {
        max_recent_records: 20,
        max_recent_in_main: 20,
        max_recent_bytes: 4_000,
        max_recent_memory,
        max_log_growth: 20_000,
        max_open_files: 3,
        max_vector_bytes,
        max_quick_merge: 10,
        ..Options::default()
    };
    let dir = tempfile::tempdir().unwrap();
    let mut engine = LsmEngine::open_with(dir.path(), options.clone()).unwrap();
    let shape = Shape {
        dimensions,
        distance,
    };
    let definition = Definition::next(None, shape);
    let set = VectorSet::new("s".parse::<SetName>().unwrap(), definition).unwrap();
    let mut branches = vec![main_branch()];
    for step in 0..8_000 / dimensions.max(20) + 100 {
        let name = branches.choose(&mut rng).unwrap().clone();
        let branch = engine.branch(name.clone());
        match rng.gen_range(0..20) {
            0 if branches.len() < 6 => {
                let new: BranchName = format!("b{step}").parse().unwrap();
                branch.create_branch(new.clone()).await.unwrap();
                branches.push(new);
            }
            1 if name != main_branch() => {
                // This can also be refused, because of branches that depend on it.
                let _ = branch.merge(OnConflict::UseBranch).await;
            }
            2 if name != main_branch() => {
                let _ = branch.refresh(OnConflict::UseParent).await;
            }
            3 => {
                drop(branch);
                drop(engine);
                engine = LsmEngine::open_with(dir.path(), options.clone()).unwrap();
            }
            // Vectors with common keys, others in front of them and behind.
            _ => {
                let changes = (0..rng.gen_range(1..8)).map(|i| {
                    let element = format!("{}", rng.gen_range(0..60));
                    let key = set.key(&element).unwrap();
                    match rng.gen_range(0..5) {
                        0 => Edit::Delete(String::from(key)),
                        1 => {
                            let key = format!("other{i}-{element}").parse().unwrap();
                            Edit::Set(key, "x".repeat(50).as_str().into())
                        }
                        _ => {
                            let text = match rng.gen_range(0..7) {
                                0 => String::new(),
                                6 => "{\"n\":6}".to_string(),
                                number => {
                                    let words = ["red", "Green", "BLUE", "other", ""];
                                    let words = (0..rng.gen_range(0..9))
                                        .map(|_| *words.choose(&mut rng).unwrap());
                                    let text = words.collect::<Vec<_>>().join(" ");
                                    format!("{{\"n\":{number},\"t\":\"{text}\"}}")
                                }
                            };
                            let element = Element {
                                vector: random_vector(&mut rng, dimensions),
                                attributes: Attributes::new(text).unwrap(),
                            };
                            Edit::Set(key, element.to_value())
                        }
                    }
                });
                // Fails if a key is in it twice.
                if let Ok(update) = Update::new(Vec::new(), changes.collect()) {
                    branch.update(update).await.unwrap();
                }
            }
        }
        let name = branches.choose(&mut rng).unwrap().clone();
        check(&engine.branch(name), &set, &mut rng);
    }
    for name in branches {
        check(&engine.branch(name), &set, &mut rng);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_search_finds_what_comparing_everything_finds() {
    // No room for vectors that were searched, some, and enough. The same for recent changes,
    // which then move to files early, also those that several branches share.
    let runs = (0..54).map(|seed| {
        // Long enough that the records don't all stay in one file. Those of the longer ones are
        // compared by their codes first.
        let dimensions = [20, 150][seed as usize / 9 % 2];
        let distance = DISTANCES[seed as usize / 18];
        let room = [0, 10_000, 10_000_000][seed as usize % 3];
        let recent = [1_000, 10_000, 10_000_000][seed as usize / 3 % 3];
        tokio::spawn(random_changes(seed, distance, dimensions, room, recent))
    });
    for run in runs.collect::<Vec<_>>() {
        run.await.unwrap();
    }
}

/// Many vectors are very similar, or even the same, so their codes don't tell which are the best.
#[tokio::test]
async fn finds_the_best_among_many_similar_vectors() {
    for distance in DISTANCES {
        find_among_similar_vectors(distance).await;
    }
}

async fn find_among_similar_vectors(distance: Distance) {
    let options = Options {
        max_recent_records: 700,
        max_recent_in_main: 700,
        ..Options::default()
    };
    let dir = tempfile::tempdir().unwrap();
    let engine = LsmEngine::open_with(dir.path(), options).unwrap();
    let branch = engine.branch(main_branch());
    let shape = Shape {
        dimensions: 200,
        distance,
    };
    let definition = Definition::next(None, shape);
    let set = VectorSet::new("s".parse::<SetName>().unwrap(), definition).unwrap();
    let mut rng = StdRng::seed_from_u64(1);
    let centers: Vec<_> = (0..4)
        .map(|_| Vector::new((0..200).map(|_| rng.gen_range(-3.0..3.0)).collect()).unwrap())
        .collect();
    let near = |rng: &mut StdRng, distance: f32| {
        let center = centers.choose(rng).unwrap().numbers().iter();
        Vector::new(
            center
                .map(|n| n + distance * rng.gen_range(-1.0..1.0))
                .collect(),
        )
        .unwrap()
    };
    for batch in 0..30 {
        let edits = (0..100).map(|i| {
            let distance = [0.0, 0.001, 0.1, 1.0][i % 4];
            let element = Element {
                vector: near(&mut rng, distance),
                attributes: Attributes::new(format!("{{\"n\":{}}}", i % 7)).unwrap(),
            };
            let key = set.key(&format!("{batch}-{i}")).unwrap();
            Edit::Set(key, element.to_value())
        });
        let update = Update::new(Vec::new(), edits.collect()).unwrap();
        branch.update(update).await.unwrap();
    }
    for _ in 0..30 {
        check(&branch, &set, &mut rng);
    }
    // The best ones are the same. Of these, those that come first by name are found.
    let snapshot = branch.snapshot().unwrap();
    for count in [10, 1000] {
        let query = Nearest {
            vector: centers[0].clone(),
            count,
            min_score: None,
            filter: None,
            with_attributes: false,
        };
        let never = AtomicBool::new(false);
        let hits = snapshot.nearest(&set, &query, &never).unwrap();
        let score = |element: &Element| score(&set, element.vector.numbers(), centers[0].numbers());
        let mut all: Vec<_> = (elements(&branch, &set).iter())
            .map(|(name, element)| (score(element), name.clone()))
            .collect();
        all.sort_by(|a, b| b.0.total_cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
        assert_eq!(hits.len(), count);
        let best = hits[0].score;
        // A longer vector can have a higher dot product than the same one.
        assert!(distance == Distance::Dot || best == hits[9].score);
        for (hit, (score, name)) in hits.iter().zip(&all) {
            assert!(is_close(&set, hit.score, *score));
            assert!(hit.score < best - 1e-9 || hit.element == *name);
        }
    }
}

#[tokio::test]
async fn compares_very_long_and_short_vectors() {
    for (distance, dimensions) in DISTANCES.into_iter().flat_map(|d| [(d, 3), (d, 200)]) {
        let dir = tempfile::tempdir().unwrap();
        let options = Options {
            max_recent_records: 8,
            max_recent_in_main: 8,
            ..Options::default()
        };
        let engine = LsmEngine::open_with(dir.path(), options).unwrap();
        let branch = engine.branch(main_branch());
        let shape = Shape {
            dimensions,
            distance,
        };
        let definition = Definition::next(None, shape);
        let set = VectorSet::new("s".parse::<SetName>().unwrap(), definition).unwrap();
        let mut rng = StdRng::seed_from_u64(3);
        // From the smallest number that there is to nearly the largest.
        let scales = [0.0, 1e-45, 1e-38, 1e-20, 1.0, 1e19, 3e38];
        let mut vectors = Vec::new();
        for (i, scale) in scales.into_iter().cycle().take(70).enumerate() {
            let numbers = (0..dimensions).map(|_| scale * rng.gen_range(-1.0f32..1.0));
            let vector = Vector::new(numbers.collect()).unwrap();
            let element = Element {
                vector: vector.clone(),
                attributes: Attributes::default(),
            };
            let key = set.key(&format!("{i}")).unwrap();
            branch.put(key, element.to_value()).await.unwrap();
            vectors.push(vector);
        }
        let never = AtomicBool::new(false);
        for vector in &vectors {
            let query = Nearest {
                vector: vector.clone(),
                count: 12,
                min_score: None,
                filter: None,
                with_attributes: false,
            };
            let snapshot = branch.snapshot().unwrap();
            let hits = snapshot.nearest(&set, &query, &never).unwrap();
            let all = vectors.iter();
            let mut all: Vec<_> = all
                .map(|other| score(&set, other.numbers(), vector.numbers()))
                .collect();
            all.sort_by(|a, b| b.total_cmp(a));
            assert_eq!(hits.len(), 12);
            for (hit, expected) in hits.iter().zip(all) {
                assert!(
                    is_close(&set, hit.score, expected),
                    "{hit:?} {expected} {shape:?}"
                );
            }
        }
    }
}

/// Without a check of each candidate, the outdated vectors would take all places.
#[tokio::test]
async fn many_better_but_outdated_vectors_take_no_places() {
    let options = Options {
        max_recent_records: 10,
        max_recent_in_main: 10,
        ..Options::default()
    };
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start_with(
        LsmEngine::open_with(dir.path(), options).unwrap(),
        AccessControl::open(dir.path(), None).unwrap(),
    )
    .await;
    let mut client = server.connect().await;
    let add = |x: &'static str, element: String| {
        client::command(&["VADD", "s", "VALUES", "2", x, "1", &element])
    };
    for round in 0..5 {
        let x = ["9", "8", "7", "6", "-1"][round];
        let adds: Vec<_> = (0..100).map(|i| add(x, format!("old{i}"))).collect();
        client.send(&adds.concat()).await;
        for _ in &adds {
            client.read().await;
        }
    }
    let rest: Vec<_> = ["0", "1"]
        .into_iter()
        .map(|x| add(x, format!("new{x}")))
        .collect();
    client.send(&rest.concat()).await;
    for _ in &rest {
        assert_eq!(client.read().await, "1");
    }
    let search = ["VSIM", "s", "VALUES", "2", "1", "0", "COUNT", "2"];
    client.expect(&search, "[new1 new0]").await;
    client.expect(&["VCARD", "s"], "102").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn searches_stop_when_their_client_leaves() {
    let server = Server::start(None).await;
    let mut client = server.connect().await;
    let adds: Vec<_> = (0..5000)
        .map(|i| {
            let (i, attributes) = (i.to_string(), "{\"a\":1}");
            client::command(&["VADD", "s", "VALUES", "1", "1", &i, "SETATTR", attributes])
        })
        .collect();
    for adds in adds.chunks(500) {
        client.send(&adds.concat()).await;
        for _ in adds {
            assert_eq!(client.read().await, "1");
        }
    }
    // Never holds, so the search has to look at all vectors.
    let filter = vec![".a == 2"; 400].join(" or ");
    let search = ["VSIM", "s", "VALUES", "1", "1", "FILTER", &filter];
    let started = Instant::now();
    client.expect(&search, "[]").await;
    let one = started.elapsed();

    // Few enough bytes that the server has read all of them before it answers the first one.
    // Otherwise it notices anyway, when it sends that answer.
    let searches = client::command(&search).repeat(3);
    let multi = [
        client::command(&["MULTI"]),
        searches.clone(),
        client::command(&["EXEC"]),
    ];
    for commands in [searches, multi.concat()] {
        assert!(commands.len() < 16 * 1024);
        for _ in 0..50 {
            server.connect().await.send(&commands).await;
        }
    }
    // A change that arrived together with a search is still made.
    let change = client::command(&["SET", "changed", "1"]);
    let mut leaving = server.connect().await;
    leaving.send(&(client::command(&search) + &change)).await;
    drop(leaving);
    // Also after a transaction that was left out, because the client was known to have left.
    let commands = [
        client::command(&search).repeat(3),
        client::command(&["MULTI"]),
        client::command(&["GET", "changed"]),
        client::command(&["EXEC"]),
        client::command(&["SET", "changed-after", "1"]),
    ];
    let mut leaving = server.connect().await;
    leaving.send(&commands.concat()).await;
    drop(leaving);
    let started = Instant::now();
    loop {
        let answer = client.call(&["VSIM", "s", "ELE", "0", "COUNT", "1"]).await;
        if answer == "[0]" {
            break;
        }
        assert!(answer.starts_with("-BUSY"), "{answer}");
        assert!(started.elapsed() < Duration::from_secs(60));
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    for key in ["changed", "changed-after"] {
        while client.call(&["GET", key]).await != "1" {
            assert!(started.elapsed() < Duration::from_secs(60), "{key}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    // Together they are 300. Allows half the time that they would take on all cores, because other
    // tests keep the machine busy too.
    let took = started.elapsed();
    let cores = std::thread::available_parallelism().unwrap().get() as u32;
    let limit = one * (150 / cores).max(4);
    assert!(took < limit, "{took:?}, and one takes {one:?}");
}

#[tokio::test]
async fn a_search_that_nobody_waits_for_ends() {
    let server = Server::start(None).await;
    let mut client = server.connect().await;
    client
        .expect(&["VADD", "s", "VALUES", "1", "1", "a"], "1")
        .await;
    let snapshot = server.engine.branch(main_branch()).snapshot().unwrap();
    let set = snapshot.vector_set("s".parse().unwrap()).unwrap().unwrap();
    assert!(snapshot
        .count_vectors(&set, &AtomicBool::new(true))
        .is_err());
}
