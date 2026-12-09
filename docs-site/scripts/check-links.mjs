import { readdir, readFile } from 'node:fs/promises'
import { relative, resolve, sep } from 'node:path'
import { parse } from 'parse5'

const origin = 'https://agentd-docs.invalid'

function readLinks(nodes, ids, links) {
  for (const node of nodes) {
    for (const { name, value } of node.attrs ?? []) {
      if (name === 'id' || (node.tagName === 'a' && name === 'name')) ids.add(value)
      if (name === 'href' || name === 'src') links.add(value)
    }
    if (node.childNodes) readLinks(node.childNodes, ids, links)
  }
}

export async function checkLinks(outDir, base) {
  const files = new Set()
  const pages = new Map()
  for (const entry of await readdir(outDir, { recursive: true, withFileTypes: true })) {
    if (!entry.isFile()) continue
    const file = resolve(entry.parentPath, entry.name)
    const name = relative(outDir, file).split(sep).join('/')
    files.add(base + name)
    if (!name.endsWith('.html')) continue

    const html = await readFile(file, 'utf8')
    const ids = new Set()
    const links = new Set()
    readLinks(parse(html).childNodes, ids, links)
    const page = { name, ids, links }
    pages.set(base + name.replace(/(^|\/)index\.html$/, '$1').replace(/\.html$/, ''), page)
  }

  // VitePress checks Markdown page links. Check rendered anchors and assets as
  // well, including Vue navigation, fragment identifiers, and raw downloads.
  const failures = new Set()
  for (const [path, { name, links }] of pages) {
    for (const href of links) {
      const url = new URL(href, origin + path)
      if (url.origin !== origin) continue
      const target = decodeURIComponent(url.pathname)
      const fragment = decodeURIComponent(url.hash.slice(1))
      const page = pages.get(target.replace(/(^|\/)index\.html$/, '$1').replace(/\.html$/, ''))
      if (page ? fragment && !page.ids.has(fragment) : !files.has(target)) {
        failures.add(name + ' → ' + href)
      }
    }
  }
  if (failures.size) {
    throw new Error('Broken links in generated documentation:\n' + [...failures].sort().join('\n'))
  }
}
