//! Keeps the documentation in step with the code: links lead somewhere, and every command and
//! setting is described.

use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};

fn read(path: impl AsRef<Path>) -> String {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join(path);
    fs::read_to_string(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()))
}

fn pages() -> Vec<PathBuf> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let docs = fs::read_dir(root.join("docs")).unwrap();
    let docs = docs.map(|entry| entry.unwrap().path());
    let mut pages: Vec<_> = docs
        .filter(|path| path.extension().is_some_and(|e| e == "md"))
        .collect();
    pages.extend(["README.md", "CHANGELOG.md"].map(|name| root.join(name)));
    pages
}

/// The lines outside of code blocks.
fn prose(text: &str) -> Vec<&str> {
    let mut in_code = false;
    let mut lines = Vec::new();
    for line in text.lines() {
        if line.trim_start().starts_with("```") {
            in_code = !in_code;
        } else if !in_code {
            lines.push(line);
        }
    }
    lines
}

/// What GitHub makes of the headings.
fn anchors(text: &str) -> HashSet<String> {
    let mut seen = HashMap::new();
    let headings = prose(text).into_iter().filter_map(|line| {
        let heading = line.trim_start_matches('#');
        (heading.len() < line.len()).then(|| heading.strip_prefix(' '))?
    });
    let mut anchors = HashSet::new();
    for heading in headings {
        let anchor: String = heading
            .to_lowercase()
            .chars()
            .filter(|c| c.is_alphanumeric() || matches!(c, ' ' | '-' | '_'))
            .map(|c| if c == ' ' { '-' } else { c })
            .collect();
        let count = seen.entry(anchor.clone()).or_insert(0);
        anchors.insert(match *count {
            0 => anchor,
            count => format!("{anchor}-{count}"),
        });
        *count += 1;
    }
    anchors
}

#[test]
fn links_lead_somewhere() {
    let mut broken = Vec::new();
    let mut checked = 0;
    for page in pages() {
        let text = read(&page);
        for line in prose(&text) {
            for link in line.split("](").skip(1) {
                let link = link.split(')').next().unwrap();
                if link.contains("://") {
                    continue;
                }
                checked += 1;
                let (path, anchor) = link.split_once('#').unwrap_or((link, ""));
                let target = match path {
                    "" => page.clone(),
                    path => page.parent().unwrap().join(path),
                };
                let found = match anchor {
                    "" => target.exists(),
                    anchor => target.is_file() && anchors(&read(&target)).contains(anchor),
                };
                if !found {
                    broken.push(format!("{}: {link}", page.display()));
                }
            }
        }
    }
    assert!(checked > 50, "only found {checked} links");
    assert!(broken.is_empty(), "broken links: {broken:#?}");
}

#[test]
fn every_page_is_in_the_menu_of_the_website() {
    let menu = read("site/.vitepress/config.mjs");
    for page in pages() {
        let name = page.file_stem().unwrap().to_str().unwrap();
        // The home page, and those that are only on GitHub.
        if ["index", "README", "CHANGELOG"].contains(&name) {
            continue;
        }
        assert!(
            menu.contains(&format!("link: '/{name}'")),
            "site/.vitepress/config.mjs doesn't have {name}"
        );
    }
}

/// Without a password, some clients leave out the branch and write to `main`.
#[test]
fn addresses_with_a_branch_have_a_password() {
    for page in pages() {
        for address in read(&page).split("redis://").skip(1) {
            let end = address.find(|c: char| c.is_whitespace() || "`\"".contains(c));
            let address = &address[..end.unwrap_or(address.len())];
            if let Some((user, _)) = address.split_once('@') {
                let password = user.split_once(':').map_or("", |(_, password)| password);
                assert!(!password.is_empty(), "{}: {address}", page.display());
            }
        }
    }
}

#[test]
fn every_setting_is_described() {
    let source = read("src/bin/server.rs");
    let described = read("docs/settings.md");
    let settings: HashSet<&str> = source
        .split('"')
        .filter(|text| text.starts_with("TORTOISE_"))
        // Only there to say that it has another name now.
        .filter(|text| *text != "TORTOISE_RESP_ADDR")
        .filter(|text| text.chars().all(|c| c.is_ascii_uppercase() || c == '_'))
        .collect();
    assert!(settings.len() > 10, "only found {settings:?}");
    for setting in settings {
        assert!(
            described.contains(&format!("| `{setting}` |")),
            "docs/settings.md doesn't have {setting}"
        );
    }
}
