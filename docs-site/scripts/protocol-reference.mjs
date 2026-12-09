import { readdir, readFile } from 'node:fs/promises'
import { join } from 'node:path'

const github = 'https://github.com/ccsert/agentd'
const protoPath = 'proto/agentd/v1'
const identifier = /^[A-Za-z_]\w*$/
const rpcSignature = /^rpc (\w+) \( (stream )?(\.?[\w.]+) \) returns \( (stream )?(\.?[\w.]+) \)$/

function commentsBefore(source, tokens, index) {
  const comments = []
  let end = tokens[index].index
  for (let i = index - 1; i >= 0; i--) {
    const { 0: value, index: start } = tokens[i]
    if (!value.startsWith('//') && !value.startsWith('/*')) break
    const gap = source.slice(start + value.length, end)
    const indent = source.slice(source.lastIndexOf('\n', start - 1) + 1, start)
    if (/\S/.test(indent) || !/^[ \t]*(?:\r?\n[ \t]*)?$/.test(gap)) break
    comments.unshift(value.replace(/^\/\/ ?|^\/\*|\*\/$/g, '').replace(/^\s*\* ?/gm, '').trim())
    end = start
  }
  return comments.join(' ')
}

function parseServices(source, filename) {
  // Tokenize comments and strings first so braces in either cannot change scope.
  const tokens = [...source.matchAll(/\/\/[^\r\n]*|\/\*[\s\S]*?\*\/|"(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*'|\.?[A-Za-z_]\w*(?:\.[A-Za-z_]\w*)*|[^\s]/g)]
  const code = tokens.map(([value], index) => ({ value, index }))
    .filter(({ value }) => !value.startsWith('//') && !value.startsWith('/*'))
  const services = []
  let depth = 0
  let service

  for (let i = 0; i < code.length; i++) {
    const { value, index } = code[i]
    if (value === 'service' && depth === 0) {
      const name = code[i + 1]?.value
      if (!name || !identifier.test(name) || code[i + 2]?.value !== '{') {
        throw new Error('Invalid service declaration in ' + filename)
      }
      service = { name, comment: commentsBefore(source, tokens, index), methods: [] }
      services.push(service)
    } else if (value === 'rpc' && service && depth === 1) {
      const signature = []
      while (i < code.length && !['{', ';'].includes(code[i].value)) {
        signature.push(code[i].value)
        i++
      }
      i-- // The next iteration handles the scope of method options, if any.
      const match = signature.join(' ').match(rpcSignature)
      if (!match) throw new Error('Invalid RPC declaration in ' + filename + ': ' + signature.join(' '))
      const [, name, clientStream, request, serverStream, response] = match
      const mode = clientStream ? (serverStream ? 'bidi' : 'client') : (serverStream ? 'server' : 'unary')
      service.methods.push({ name, request, response, mode, comment: commentsBefore(source, tokens, index) })
    }
    if (value === '{') depth++
    if (value === '}') {
      depth--
      if (depth === 0) service = undefined
    }
  }
  return services
}

const copy = {
  zh: {
    title: 'Protobuf RPC 契约参考',
    intro: '本页由 agentd 的 Protobuf 源文件生成。下表列出每个服务的方法、消息类型和流式模式。源码中的注释保留原文。',
    sources: 'Protobuf 源文件',
    source: 'GitHub 源码',
    raw: '下载原始 .proto',
    columns: ['RPC', '请求类型', '响应类型', '流式模式', '源码注释'],
    modes: { unary: '单次请求', server: '服务端流', client: '客户端流', bidi: '双向流' },
  },
  en: {
    title: 'Protobuf RPC Reference',
    intro: 'Generated from the agentd Protobuf source. The tables list each service method, its message types, and its streaming mode, with comments from the contract.',
    sources: 'Protobuf source files',
    source: 'GitHub source',
    raw: 'Download raw .proto',
    columns: ['RPC', 'Request', 'Response', 'Streaming mode', 'Source comment'],
    modes: { unary: 'Unary', server: 'Server stream', client: 'Client stream', bidi: 'Bidirectional stream' },
  },
}

function safeComment(value) {
  return value.replace(/[&<>|[\]{}]/g, (char) => '&#' + char.charCodeAt(0) + ';').replace(/\s+/g, ' ').trim()
}

function markdownTableRow(cells) {
  return '| ' + cells.join(' | ') + ' |'
}

export async function readProtocol(repo) {
  const files = (await readdir(join(repo, protoPath))).filter((name) => name.endsWith('.proto')).sort()
  return Promise.all(files.map(async (name) => {
    const source = await readFile(join(repo, protoPath, name), 'utf8')
    return { name, source, services: parseServices(source, name) }
  }))
}

export function protocolMarkdown(contract, version, locale) {
  const labels = copy[locale]
  const spec = [
    '# ' + labels.title, '', labels.intro, '',
    'agentd v' + version + ' · `agentd.v1`', '',
    '## ' + labels.sources, '',
  ]
  for (const { name } of contract) {
    const path = protoPath + '/' + name
    const download = (locale === 'en' ? '../' : './') + path
    spec.push('- ' + name + ' · [' + labels.source + '](' + github + '/blob/main/' + path +
      ') · <a href="' + download + '" download>' + labels.raw + '</a>')
  }
  for (const { name, services } of contract) {
    for (const service of services) {
      spec.push('', '## ' + service.name, '', '`' + name + '`', '')
      if (service.comment) spec.push(safeComment(service.comment), '')
      spec.push(markdownTableRow(labels.columns), markdownTableRow(labels.columns.map(() => '---')))
      for (const method of service.methods) {
        spec.push(markdownTableRow([
          ...[method.name, method.request, method.response].map((value) => '`' + value + '`'),
          labels.modes[method.mode],
          safeComment(method.comment) || '—',
        ]))
      }
    }
  }
  return spec.join('\n') + '\n'
}
