import { existsSync, statSync } from 'node:fs'
import { dirname, isAbsolute, relative, resolve, sep } from 'node:path'
import { fileURLToPath } from 'node:url'
import { defineConfig, type DefaultTheme } from 'vitepress'

const repo = fileURLToPath(new URL('../../', import.meta.url))
const docs = resolve(repo, 'docs')
const source = process.env.AGENTD_DOCS_SOURCE
const base = process.env.AGENTD_DOCS_BASE || '/agentd/'
const github = 'https://github.com/ccsert/agentd'

if (!/^\/(?:[\w-]+\/)*$/.test(base)) {
  throw new Error('AGENTD_DOCS_BASE must be / or a slash-delimited mount path, e.g. /agentd/.')
}

function inside(dir: string, path: string) {
  const name = relative(dir, path)
  return name !== '..' && !name.startsWith('..' + sep) && !isAbsolute(name)
}

const nav = [
  ['/getting-started', '快速上手', 'Quickstart'],
  ['/cli-reference', 'CLI 参考', 'CLI'],
  ['/configuration', '配置参考', 'Config'],
  ['/sdk-guide', 'SDK 指南', 'SDK Guide'],
  ['/architecture', '架构与协议', 'Architecture'],
  ['/protocol-reference', '契约参考', 'Contract Reference'],
]

const groups = [
  {
    label: ['总览', 'Overview'],
    items: [
      ['/', '文档首页', 'Documentation home'],
      ['/getting-started', '快速上手指南', 'Getting started'],
    ],
  },
  {
    label: ['使用与集成', 'Guides & Integration'],
    items: [
      ['/cli-reference', 'CLI 命令参考', 'CLI command reference'],
      ['/configuration', 'Profile 配置参考', 'Profile configuration'],
      ['/integration-modes', '接入模式与一键入网', 'Integration modes & machine enrollment'],
      ['/sdk-guide', '多语言 SDK 与控制面接入', 'SDKs & control plane integration'],
      ['/operations', '运维与隔离验证手册', 'Operations & hardening'],
    ],
  },
  {
    label: ['架构与协议', 'Architecture & Protocol'],
    items: [
      ['/architecture', '系统架构规格', 'System architecture'],
      ['/protocol-v1', '协议规格 agentd.v1', 'agentd.v1 protocol specification'],
      ['/sandbox-execution', '容器隔离执行规格', 'Container-isolated execution'],
      ['/host-interactions', '宿主交互与审批恢复', 'Host interaction recovery'],
      ['/model-catalog', '运行时模型目录探测', 'Runtime model discovery'],
      ['/protocol-reference', 'Protobuf RPC 契约参考', 'Protobuf RPC reference'],
    ],
  },
  {
    label: ['Runtime 驱动与生态', 'Runtimes & Drivers'],
    items: [
      ['/driver-spec', 'Runtime Driver 与扩展规范', 'Runtime drivers & extensions'],
      ['/runtime-compatibility', 'Runtime 兼容性矩阵', 'Runtime compatibility matrix'],
    ],
  },
  {
    label: ['原生与独立进程驱动', 'Native & Dedicated Drivers'],
    collapsed: true,
    items: [
      ['/dsh', 'DSH 原生驱动', 'DSH native driver'],
      ['/qwen', 'Qwen 原生驱动', 'Qwen native driver'],
      ['/kimi', 'Kimi KAP 驱动', 'Kimi KAP driver'],
      ['/bottega', 'Bottega 原生驱动', 'Bottega driver'],
      ['/droid', 'Factory Droid 驱动', 'Factory Droid driver'],
      ['/muse', 'Muse Code 驱动', 'Muse Code driver'],
      ['/qoder', 'Qoder SDK daemon', 'Qoder SDK daemon'],
    ],
  },
  {
    label: ['工程与演进', 'Engineering & Roadmap'],
    collapsed: true,
    items: [
      ['/ROADMAP', '演进路线图与 Non-Goals', 'Roadmap & non-goals'],
      ['/CONVENTIONS', '工程规范与框架清单', 'Engineering conventions'],
    ],
  },
]

function navigation(english: boolean) {
  const index = english ? 2 : 1
  const prefix = english ? '/en' : ''
  const linkItems = (items: string[][]) => items.map((item) => ({ text: item[index], link: prefix + item[0] }))
  return {
    nav: linkItems(nav),
    sidebar: groups.map(({ label, items, collapsed }) => ({
      text: label[index - 1],
      items: linkItems(items),
      collapsed,
    })),
  }
}

const chineseSearch = {
  button: { buttonText: '搜索', buttonAriaLabel: '搜索文档' },
  modal: {
    displayDetails: '显示详细结果',
    resetButtonTitle: '清空搜索',
    backButtonTitle: '关闭搜索',
    noResultsText: '没有找到结果',
    footer: {
      selectText: '选择', selectKeyAriaLabel: '回车键',
      navigateText: '浏览', navigateUpKeyAriaLabel: '上方向键', navigateDownKeyAriaLabel: '下方向键',
      closeText: '关闭', closeKeyAriaLabel: '退出键',
    },
  },
}

const englishSearch = {
  button: { buttonText: 'Search', buttonAriaLabel: 'Search the documentation' },
  modal: {
    displayDetails: 'Display detailed results',
    resetButtonTitle: 'Clear search',
    backButtonTitle: 'Close search',
    noResultsText: 'No results for',
    footer: {
      selectText: 'to select', selectKeyAriaLabel: 'Enter',
      navigateText: 'to navigate', navigateUpKeyAriaLabel: 'Up arrow', navigateDownKeyAriaLabel: 'Down arrow',
      closeText: 'to close', closeKeyAriaLabel: 'Escape',
    },
  },
}

const chineseDescription = '纯 Go AI Agent 执行微内核、守护进程与多语言 SDK。'
const englishDescription = 'A pure-Go execution microkernel, daemon, and polyglot SDK for AI agents.'

export default defineConfig<DefaultTheme.Config>({
  title: 'agentd',
  description: chineseDescription,
  srcDir: source,
  srcExclude: ['assets/**', 'public/**', 'node_modules/**'],
  base,
  cleanUrls: true,
  assetsDir: '_assets',
  ignoreDeadLinks: false,
  head: [['link', { rel: 'icon', type: 'image/png', href: base + 'assets/brand/agentd-mark.png' }]],
  markdown: {
    config(md) {
      // Secret placeholders use literal double braces, including in inline code.
      const renderCode = md.renderer.rules.code_inline!
      md.renderer.rules.code_inline = (...args) => renderCode(...args).replace('<code', '<code v-pre')

      const renderLink = md.renderer.rules.link_open!
      md.renderer.rules.link_open = (tokens, index, options, env, self) => {
        const token = tokens[index]
        const href = token.attrGet('href')
        if (href && !/^(?:[/#?]|\w[\w+.-]*:)/.test(href)) {
          const [, path, suffix] = href.match(/^([^?#]+)(.*)$/s)!
          const original = resolve(docs, env.relativePath)
          const target = resolve(dirname(original), decodeURI(path))
          if (inside(repo, target) && !inside(docs, target) && existsSync(target)) {
            const view = statSync(target).isDirectory() ? 'tree' : 'blob'
            const name = relative(repo, target).split(sep).map(encodeURIComponent).join('/')
            token.attrSet('href', github + '/' + view + '/main/' + name + suffix)
          }
        }
        return renderLink(tokens, index, options, env, self)
      }
    },
  },
  themeConfig: {
    siteTitle: 'agentd',
    logo: { src: '/assets/brand/agentd-mark.png', alt: '' },
    socialLinks: [{ icon: 'github', link: github }],
    outline: { level: [2, 3] },
    search: {
      provider: 'local',
      options: {
        miniSearch: {
          options: {
            // Overlapping Han pairs let Chinese queries match unspaced text.
            tokenize: (text: string) => (text.match(/\p{Script=Han}+|[\p{L}\p{N}]+/gu) ?? [])
              .flatMap((word) => {
                const chars = Array.from(word)
                return /^\p{Script=Han}/u.test(word) && chars.length > 1
                  ? chars.slice(1).map((char, index) => chars[index] + char)
                  : [word]
              }),
          },
          searchOptions: { combineWith: 'AND' },
        },
        translations: chineseSearch,
        locales: { en: { translations: englishSearch } },
      },
    },
  },
  locales: {
    root: {
      lang: 'zh-CN',
      label: '简体中文',
      title: 'agentd 文档',
      description: chineseDescription,
      themeConfig: {
        ...navigation(false),
        langMenuLabel: '简体中文',
        returnToTopLabel: '回到顶部',
        sidebarMenuLabel: '文档导航',
        darkModeSwitchLabel: '外观',
        lightModeSwitchTitle: '切换为浅色',
        darkModeSwitchTitle: '切换为深色',
        outline: { level: [2, 3], label: '本页目录' },
        docFooter: { prev: '上一篇', next: '下一篇' },
        skipToContentLabel: '跳到正文',
        footer: { message: '采用 Apache 2.0 许可证发布。' },
      },
    },
    en: {
      lang: 'en-US',
      label: 'English',
      link: '/en/',
      title: 'agentd Documentation',
      description: englishDescription,
      themeConfig: {
        ...navigation(true),
        langMenuLabel: 'English',
        outline: { level: [2, 3], label: 'On this page' },
        footer: { message: 'Released under the Apache 2.0 License.' },
      },
    },
  },
})
