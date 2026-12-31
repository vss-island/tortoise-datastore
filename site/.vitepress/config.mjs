// The documentation website. Its pages are in docs/, see docs/testing.md.
import { fileURLToPath } from 'node:url'
import { defineConfig } from 'vitepress'

const repository = 'https://github.com/vss-island/tortoise-datastore'
const base = '/tortoise-datastore/'

/** The anchors that GitHub makes, so that a link works in both places. */
const slugify = (heading) =>
  heading.trim().toLowerCase().replace(/[^\p{L}\p{N} _-]/gu, '').replaceAll(' ', '-')

/** What isn't in docs/, such as code, is on GitHub. */
function linkToRepository(md) {
  md.core.ruler.push('link_to_repository', ({ tokens }) => {
    for (const token of tokens.flatMap((token) => token.children ?? [])) {
      const href = token.attrGet('href')
      if (token.type === 'link_open' && href?.startsWith('../')) {
        token.attrSet('href', `${repository}/blob/main/${href.slice(3)}`)
      }
    }
  })
}

const start = {
  text: 'Start here',
  items: [
    { text: 'Quickstart', link: '/quickstart' },
    { text: 'How it works', link: '/concepts' },
    { text: 'Tutorial: two agents', link: '/walkthrough' },
    { text: 'Connect', link: '/connect' },
  ],
}
const guides = {
  text: 'Guides',
  items: [
    { text: 'Branches', link: '/branches' },
    { text: 'Settle conflicts', link: '/conflicts' },
    { text: 'Safe updates', link: '/safe-updates' },
    { text: 'Vector search', link: '/vectors' },
    { text: 'Search by words', link: '/text-search' },
    { text: 'Find keys by a field', link: '/finding-keys' },
    { text: 'Hear about changes', link: '/watching' },
    { text: 'Use a Redis client', link: '/redis' },
  ],
}
const reference = {
  text: 'Reference',
  items: [
    { text: 'All commands', link: '/commands' },
    { text: 'Commands for keys', link: '/commands-keys' },
    { text: 'Commands for branches', link: '/commands-branches' },
    { text: 'Commands for vectors', link: '/commands-vectors' },
    { text: 'Commands for tokens and backups', link: '/commands-server' },
    { text: 'Errors and limits', link: '/errors' },
    { text: 'Settings', link: '/settings' },
  ],
}
const run = {
  text: 'Run a server',
  items: [
    { text: 'Set it up for others', link: '/operations' },
    { text: 'Limit access', link: '/access' },
    { text: 'Monitoring', link: '/monitoring' },
    { text: 'Disk and memory', link: '/sizing' },
    { text: 'Backups', link: '/backups' },
    { text: 'Keep a live copy', link: '/live-copy' },
    { text: 'Damaged files and upgrades', link: '/recovery' },
  ],
}
const develop = {
  text: 'Work on Tortoise',
  items: [
    { text: 'Testing', link: '/testing' },
    { text: 'Protocol', link: '/protocol' },
    { text: 'Storage format', link: '/format' },
    { text: 'Changes', link: `${repository}/blob/main/CHANGELOG.md` },
  ],
}

export default defineConfig({
  title: 'Tortoise',
  description: 'A key-value store and vector database with cheap branches',
  lang: 'en',
  base,
  srcDir: '../docs',
  outDir: '../target/site',
  cacheDir: '../target/site-cache',
  cleanUrls: true,
  head: [['link', { rel: 'icon', type: 'image/svg+xml', href: `${base}logo.svg` }]],
  vite: {
    publicDir: '../site/public',
    // The pages are outside of the folder that has the packages.
    resolve: { alias: { vue: fileURLToPath(new URL('../node_modules/vue', import.meta.url)) } },
  },
  markdown: {
    anchor: { slugify },
    config: linkToRepository,
  },
  themeConfig: {
    logo: '/logo.svg',
    nav: [
      { text: 'Get started', link: '/quickstart' },
      { text: 'Guides', link: '/branches' },
      { text: 'Commands', link: '/commands' },
      { text: 'Run a server', link: '/operations' },
    ],
    sidebar: [start, guides, reference, run, { ...develop, collapsed: true }],
    outline: [2, 3],
    search: { provider: 'local' },
    socialLinks: [{ icon: 'github', link: repository }],
    editLink: { pattern: `${repository}/edit/main/docs/:path`, text: 'Edit this page on GitHub' },
  },
})
