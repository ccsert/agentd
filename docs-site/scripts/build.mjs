import { cp, mkdir, readFile, writeFile } from 'node:fs/promises'
import { join } from 'node:path'
import { fileURLToPath } from 'node:url'
import { build } from 'vitepress'
import { checkLinks } from './check-links.mjs'
import { protocolMarkdown, readProtocol } from './protocol-reference.mjs'

const repo = fileURLToPath(new URL('../../', import.meta.url))
const [, , source, outDir] = process.argv
if (!source || !outDir) throw new Error('Usage: build.mjs STAGING_DIR SITE_DIR')

const docs = join(repo, 'docs')
const publicDir = join(source, 'public')
const rawDir = join(publicDir, 'proto/agentd/v1')
process.env.AGENTD_DOCS_SOURCE = source

await cp(docs, source, {
  recursive: true,
  filter: (path) => path !== join(docs, 'assets'),
})
await mkdir(rawDir, { recursive: true })
await cp(join(docs, 'assets'), join(publicDir, 'assets'), { recursive: true })

const [contract, version] = await Promise.all([
  readProtocol(repo),
  readFile(join(repo, 'VERSION'), 'utf8'),
])
await Promise.all([
  ...contract.map(({ name, source }) => writeFile(join(rawDir, name), source)),
  writeFile(join(source, 'protocol-reference.md'), protocolMarkdown(contract, version.trim(), 'zh'), { flag: 'wx' }),
  writeFile(join(source, 'en/protocol-reference.md'), protocolMarkdown(contract, version.trim(), 'en'), { flag: 'wx' }),
])

const bridges = {
  ROADMAP: [
    '# Roadmap & non-goals',
    'The [Chinese roadmap](../ROADMAP.md) tracks milestones, architectural boundaries, and the criteria for a 1.0 release.',
    'For the English history of shipped changes, see the [changelog](../../CHANGELOG.md).',
  ],
  CONVENTIONS: [
    '# Engineering conventions',
    'The [Chinese engineering conventions](../CONVENTIONS.md) list the approved libraries, architectural guardrails, and compatibility rules.',
    'For development setup, checks, and the contribution process in English, see the [contribution guide](../../CONTRIBUTING.md).',
  ],
}
for (const [name, [heading, ...paragraphs]] of Object.entries(bridges)) {
  const page = ['---', 'search: false', '---', '', heading, '', paragraphs.join('\n\n'), '']
  await writeFile(join(source, 'en', name + '.md'), page.join('\n'), { flag: 'wx' })
}

let base
await build(join(repo, 'docs-site'), {
  outDir,
  onAfterConfigResolve(config) {
    base = config.site.base
    config.tempDir = join(source, '.ssr')
    config.cacheDir = join(source, '.cache')
  },
})
await checkLinks(outDir, base)
