<script setup lang="ts">
import { computed } from 'vue'
import { useData, withBase } from 'vitepress'
import { ArrowDownRight, ArrowRight, Database, GitBranch, Network, Plug, ShieldCheck, Waypoints } from 'lucide-vue-next'
import ThemeDiagram from './ThemeDiagram.vue'

const { lang } = useData()
const english = computed(() => lang.value === 'en-US')
const href = (path: string) => withBase((english.value ? '/en' : '') + path)

const copy = computed(() => english.value ? {
  headline: ['Run agent CLIs.', 'One open API.', 'Replay your runs.'],
  intro: 'Run Codex, Claude Code, Pi, OpenCode, and other supported CLIs on your machine. Manage workspaces and replay redacted run records through the CLI or the Go, TypeScript, and Java SDKs.',
  start: 'Quickstart',
  sdk: 'Explore the SDKs',
  metrics: [
    ['Pure Go', 'Static builds for macOS, Linux & Windows'],
    ['5 families', 'Built-in drivers with ACP & plugin extensions'],
    ['agentd.v1', 'Shared Protobuf contract across all SDKs'],
    ['SQLite WAL', 'Persisted records with cursor-based replay'],
  ],
  featuresTitle: 'Run, integrate, and operate agents',
  features: [
    ['Five built-in families & plugin SPIs', 'Codex, Claude Code, Pi, Cursor, and ACP, with zero-code YAML registration and polyglot go-plugin extensions.'],
    ['Three deployment topologies & hybrid sync', 'Local direct, outbound tunnel, and asynchronous local-first sync. No public inbound port required.'],
    ['SQLite WAL & long-running reliability', 'One lossless stream, cursor-based replay, stall detection, recovery handoff, and lease fencing.'],
    ['Parallel worktrees & snapshots', 'Local Git and non-Git shadow worktrees, three-way merge checks, portable .tar.gz snapshots, and Docker companion containers for host workdirs.'],
    ['Credential redaction & per-Profile vault', 'Mandatory Redactor, named secret placeholders, and credential references in subprocess environments.'],
    ['First-class SDKs & a Protobuf contract', 'Connect, gRPC, and gRPC-Web on one port, with Go, TypeScript, and Java 17 SDKs.'],
  ],
  diagramsTitle: 'Architecture & durability',
  diagrams: [
    ['Microkernel and three topologies', 'Local SDK clients and outbound control-plane connectivity share a pure-Go microkernel and its plugin boundaries.', 'System architecture'],
    ['Lossless stream and credential boundary', 'Records pass through mandatory redaction and the SQLite WAL before local replay and durable control-plane sync.', 'Protocol specification'],
  ],
  showcase: 'Run locally or integrate with an SDK',
  quickstart: 'Run your first agent',
  quickstartNote: 'Follow the quickstart to configure a workspace root and authenticate Codex. Start the daemon in one terminal, then run the remaining commands from an allowed Git repository in another.',
  prompt: 'Summarize this repository.',
  cli: 'CLI command reference',
  sdkTitle: 'Polyglot SDKs & control planes',
  sdkNotes: [
    'Connect on TCP, or supply a local socket transport.',
    'Generated Protobuf and Connect descriptors for Node and browser clients.',
    'gRPC client for local APIs and stubs for control-plane services.',
    'Extend runtimes, workspaces, or hooks from a separate process.',
  ],
  sdkLink: 'SDK & integration guide',
} : {
  headline: ['运行 Agent CLI。', '统一执行接口。', '任务记录可回放。'],
  intro: '在自己的机器上运行 Codex、Claude Code、Pi、OpenCode 等受支持的 CLI。通过命令行或 Go、TypeScript、Java SDK 管理工作区并回放脱敏任务记录。',
  start: '快速上手',
  sdk: '多语言 SDK 指南',
  metrics: [
    ['纯 Go', 'macOS、Linux 和 Windows 静态构建'],
    ['5 个协议族', '内置驱动、ACP 与外置插件扩展'],
    ['agentd.v1', '各语言 SDK 共享 Protobuf 契约'],
    ['SQLite WAL', '任务记录持久化并按游标回放'],
  ],
  featuresTitle: '运行、接入与运维',
  features: [
    ['5 大内置协议族与插件 SPI', 'Codex、Claude Code、Pi、Cursor、ACP，支持 YAML 零代码接入与多语言 go-plugin 扩展。'],
    ['三类部署拓扑与混合同步', '纯本机直连、主动出站隧道与本地优先异步融合，零入站端口暴露。'],
    ['SQLite WAL 与长任务可靠性', '无损单流、断线游标续传、停滞看门狗、结构化崩溃恢复交接与租约围栏。'],
    ['并发 Worktree 与快照', '本地与非 Git 影子 Worktree、三方合并预检、便携 .tar.gz 快照，以及挂载宿主工作目录的 Docker 伴生容器。'],
    ['记录脱敏与 Profile 密钥库', '记录落盘前统一脱敏，支持具名密钥占位符与子进程环境变量引用。'],
    ['三语言一等 SDK 与 Protobuf 契约', '单端口兼容 Connect / gRPC / gRPC-Web，提供 Go、TypeScript 与 Java 17 SDK。'],
  ],
  diagramsTitle: '架构与持久性',
  diagrams: [
    ['微内核与三类运行拓扑', '本机 SDK 与出站控制面共享纯 Go 微内核及插件边界。', '系统架构规格'],
    ['无损单流与凭据边界', '记录经强制脱敏与 SQLite WAL 持久化后，供本机回放与控制面可靠同步。', '协议规格'],
  ],
  showcase: '本机上手与 SDK 接入',
  quickstart: '运行第一个 Agent 任务',
  quickstartNote: '按上手指南配置工作区根目录，并登录 Codex。在一个终端启动守护进程，再从另一个终端进入允许访问的 Git 仓库并执行其余命令。',
  prompt: '总结当前仓库的模块划分。',
  cli: 'CLI 命令参考',
  sdkTitle: '多语言 SDK 与控制面',
  sdkNotes: [
    '通过 TCP 使用 Connect，也可接入本机套接字传输。',
    '为 Node 与浏览器客户端提供生成的 Protobuf 与 Connect 描述符。',
    '通过 gRPC 调用本机 API，或用生成的服务接口实现控制面。',
    '在独立进程中扩展驱动、工作区或生命周期钩子。',
  ],
  sdkLink: 'SDK 与接入指南',
})

const features = [
  { icon: Plug, link: '/driver-spec' },
  { icon: Network, link: '/architecture' },
  { icon: Database, link: '/operations' },
  { icon: GitBranch, link: '/getting-started' },
  { icon: ShieldCheck, link: '/configuration' },
  { icon: Waypoints, link: '/protocol-reference' },
]
const diagrams = [
  { name: 'architecture', link: '/architecture' },
  { name: 'durability', link: '/protocol-v1' },
] as const
const sdkNames = ['Go · connect-go', 'TypeScript · @agentd/sdk', 'Java 17 · grpc-java', 'Plugins · hashicorp/go-plugin']

const quickstart = computed(() => [
  'agentd daemon run --local',
  '',
  'agentd doctor',
  'agentd run --runtime codex --local-worktree \\',
  '  --close-after-turn --workdir "$PWD" \\',
  '  "' + copy.value.prompt + '"',
].join('\n'))
</script>

<template>
  <div class="agentd-home">
    <section class="agentd-hero agentd-wrap" aria-labelledby="agentd-headline">
      <div class="agentd-hero-copy">
        <h1 id="agentd-headline">
          {{ copy.headline[0] }}<br>
          {{ copy.headline[1] }}<br>
          <span>{{ copy.headline[2] }}</span>
        </h1>
        <p class="agentd-intro">{{ copy.intro }}</p>
        <div class="agentd-actions">
          <a class="agentd-button agentd-primary" :href="href('/getting-started')">{{ copy.start }} <ArrowRight :size="16" aria-hidden="true" /></a>
          <a class="agentd-button agentd-secondary" :href="href('/sdk-guide')">{{ copy.sdk }} <ArrowDownRight :size="16" aria-hidden="true" /></a>
        </div>
      </div>
      <div class="agentd-hero-art" aria-hidden="true">
        <div class="agentd-art-frame"></div>
        <img :src="withBase('/assets/brand/agentd-mark.png')" alt="" width="208" height="208" fetchpriority="high">
      </div>
    </section>

    <div class="agentd-evidence">
      <dl class="agentd-wrap agentd-metrics">
        <div v-for="[value, label] in copy.metrics" :key="value">
          <dt>{{ label }}</dt>
          <dd>{{ value }}</dd>
        </div>
      </dl>
    </div>

    <section class="agentd-wrap agentd-features">
      <h2>{{ copy.featuresTitle }}</h2>
      <div class="agentd-feature-grid">
        <a v-for="(feature, index) in features" :key="feature.link" class="agentd-feature" :href="href(feature.link)">
          <div class="agentd-feature-icons" aria-hidden="true">
            <span class="agentd-feature-icon"><component :is="feature.icon" :size="19" :stroke-width="1.65" /></span>
            <ArrowRight class="agentd-feature-arrow" :size="16" :stroke-width="1.7" />
          </div>
          <h3>{{ copy.features[index][0] }}</h3>
          <p>{{ copy.features[index][1] }}</p>
        </a>
      </div>
    </section>

    <section class="agentd-wrap agentd-home-section">
      <h2>{{ copy.diagramsTitle }}</h2>
      <figure v-for="(diagram, index) in diagrams" :key="diagram.name" class="agentd-home-figure">
        <ThemeDiagram :name="diagram.name" :alt="copy.diagrams[index][1]" />
        <figcaption>
          <span>{{ copy.diagrams[index][0] }}</span>
          <a :href="href(diagram.link)">{{ copy.diagrams[index][2] }} <ArrowRight :size="15" aria-hidden="true" /></a>
        </figcaption>
      </figure>
    </section>

    <section class="agentd-wrap agentd-home-section">
      <h2>{{ copy.showcase }}</h2>
      <div class="agentd-showcase">
        <article class="agentd-showcase-card">
          <h3>{{ copy.quickstart }}</h3>
          <p>{{ copy.quickstartNote }}</p>
          <pre tabindex="0"><code>{{ quickstart }}</code></pre>
          <a :href="href('/cli-reference')">{{ copy.cli }} <ArrowRight :size="15" aria-hidden="true" /></a>
        </article>
        <article class="agentd-showcase-card">
          <h3>{{ copy.sdkTitle }}</h3>
          <dl>
            <div v-for="(name, index) in sdkNames" :key="name">
              <dt>{{ name }}</dt>
              <dd>{{ copy.sdkNotes[index] }}</dd>
            </div>
          </dl>
          <a :href="href('/sdk-guide')">{{ copy.sdkLink }} <ArrowRight :size="15" aria-hidden="true" /></a>
        </article>
      </div>
    </section>
  </div>
</template>
