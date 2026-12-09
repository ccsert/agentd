<script setup lang="ts">
import { computed } from 'vue'
import { useData, withBase } from 'vitepress'
import { ArrowDownRight, ArrowRight, Database, GitBranch, Network, Plug, ShieldCheck, Waypoints } from 'lucide-vue-next'
import ThemeDiagram from './ThemeDiagram.vue'

const { lang } = useData()
const english = computed(() => lang.value === 'en-US')
const href = (path: string) => withBase((english.value ? '/en' : '') + path)

const copy = computed(() => english.value ? {
  category: 'UNIVERSAL AI AGENT EXECUTION MICROKERNEL',
  headline: ['One pure-Go binary.', 'One open contract.', 'Every Agent CLI.'],
  intro: 'Connect coding agents on laptops and compute hosts to any control plane or orchestration shell, with one lossless stream, SQLite WAL, no plaintext credentials in the ledger, and Go, TypeScript, and Java SDKs.',
  start: '5-minute quickstart',
  sdk: 'Explore the SDKs',
  metrics: [
    ['CGO_ENABLED=0', 'Static binary · 5 platform targets'],
    ['5 families / 12+', 'Built-in runtimes, zero-code ACP & plugins'],
    ['34 sets', 'Golden wire fixtures across Go, TS & Java'],
    ['15 gates', 'Chaos and race recovery checks'],
  ],
  featuresTitle: 'Run, integrate, and operate agents',
  features: [
    ['Five built-in families & plugin SPIs', 'Codex, Claude Code, Pi, Cursor, and ACP, with zero-code YAML registration and polyglot go-plugin extensions.'],
    ['Three deployment topologies & hybrid sync', 'Local direct, outbound tunnel, and asynchronous local-first sync. No public inbound port required.'],
    ['SQLite WAL & long-running reliability', 'One lossless stream, cursor-based replay, stall detection, recovery handoff, and lease fencing.'],
    ['Parallel worktrees, snapshots & isolation', 'Local Git and non-Git shadow worktrees, three-way merge checks, portable .tar.gz snapshots, and Docker workspaces.'],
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
  quickstartNote: 'Start the daemon in one terminal. Run the next two commands from a Git repository in a second terminal.',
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
  category: '通用 AI AGENT 执行微内核',
  headline: ['纯 Go 单二进制。', '一套开放协议。', '驱动所有 Agent CLI。'],
  intro: '以无损单流、SQLite WAL 持久化、零明文凭据与 Go / TypeScript / Java 三语言 SDK，将本机或算力机上的编程 Agent 接入任意控制面与编排壳。',
  start: '5 分钟快速上手',
  sdk: '多语言 SDK 指南',
  metrics: [
    ['CGO_ENABLED=0', '纯静态单二进制 · 5 大平台'],
    ['5 协议族 / 12+', '内置 Runtime + 零代码 ACP 与插件'],
    ['34 组', 'Go / TS / Java 黄金 Wire 夹具'],
    ['15 项', '混沌故障与竞态恢复门禁'],
  ],
  featuresTitle: '运行、接入与运维',
  features: [
    ['5 大内置协议族与插件 SPI', 'Codex、Claude Code、Pi、Cursor、ACP，支持 YAML 零代码接入与多语言 go-plugin 扩展。'],
    ['三类部署拓扑与混合同步', '纯本机直连、主动出站隧道与本地优先异步融合，零入站端口暴露。'],
    ['SQLite WAL 与长任务可靠性', '无损单流、断线游标续传、停滞看门狗、结构化崩溃恢复交接与租约围栏。'],
    ['并发 Worktree、快照与隔离', '本地与非 Git 影子 Worktree、三方合并预检、便携 .tar.gz 快照与 Docker 工作区。'],
    ['零明文凭据与 Profile 密钥库', '内置不可绕过 Redactor、具名占位符密钥库与子进程环境变量凭据引用。'],
    ['三语言一等 SDK 与 Protobuf 契约', '单端口兼容 Connect / gRPC / gRPC-Web，提供 Go、TypeScript 与 Java 17 SDK。'],
  ],
  diagramsTitle: '架构与持久性',
  diagrams: [
    ['微内核与三类运行拓扑', '本机 SDK 与出站控制面共享纯 Go 微内核及插件边界。', '系统架构规格'],
    ['无损单流与凭据边界', '记录经强制脱敏与 SQLite WAL 持久化后，供本机回放与控制面可靠同步。', '协议规格'],
  ],
  showcase: '本机上手与 SDK 接入',
  quickstart: '运行第一个 Agent 任务',
  quickstartNote: '在一个终端启动守护进程，再打开另一个终端，从 Git 仓库执行后两条命令。',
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
        <p class="agentd-category">{{ copy.category }}</p>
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
        <div class="agentd-art-ring"></div>
        <img :src="withBase('/assets/brand/agentd-mark.svg')" alt="" width="208" height="208" fetchpriority="high">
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
