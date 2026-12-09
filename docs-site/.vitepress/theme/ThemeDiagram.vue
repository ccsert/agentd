<script setup lang="ts">
import { withBase } from 'vitepress'

const heights = {
  architecture: 680,
  durability: 460,
} as const

defineProps<{
  name: keyof typeof heights
  alt: string
}>()
</script>

<template>
  <div class="agentd-diagram">
    <picture v-for="mode in ['light', 'dark']" :key="mode" :class="'only-' + mode">
      <img
        :src="withBase('/assets/diagrams/agentd-' + name + '-' + mode + '.svg')"
        :alt="alt"
        width="1280"
        :height="heights[name]"
        loading="lazy"
        decoding="async"
      >
    </picture>
  </div>
</template>
