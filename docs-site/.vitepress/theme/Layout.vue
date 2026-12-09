<script setup lang="ts">
import { nextTick, provide } from 'vue'
import { useData } from 'vitepress'
import DefaultTheme from 'vitepress/theme'
import HomeLanding from './HomeLanding.vue'

const { isDark } = useData()
let active: ViewTransition | undefined
let pendingDark: boolean | undefined

provide('toggle-appearance', async (event: MouseEvent) => {
  const nextDark = !(pendingDark ?? isDark.value)
  active?.skipTransition()
  const commit = () => { isDark.value = nextDark }

  if (!document.startViewTransition || matchMedia('(prefers-reduced-motion: reduce)').matches) {
    commit()
    return
  }

  const button = (event.currentTarget as HTMLElement).getBoundingClientRect()
  const x = event.detail === 0 ? button.x + button.width / 2 : event.clientX
  const y = event.detail === 0 ? button.y + button.height / 2 : event.clientY
  const radius = Math.hypot(Math.max(x, innerWidth - x), Math.max(y, innerHeight - y))
  const root = document.documentElement
  let transition: ViewTransition
  try {
    transition = document.startViewTransition(async () => {
      commit()
      await nextTick()
    })
  } catch {
    commit()
    return
  }
  active = transition
  pendingDark = nextDark
  root.dataset.themeSwitching = 'true'

  try {
    await transition.ready
    if (active !== transition) return
    root.animate(
      { clipPath: [`circle(0px at ${x}px ${y}px)`, `circle(${radius}px at ${x}px ${y}px)`] },
      { duration: 480, easing: 'cubic-bezier(0.22, 1, 0.36, 1)', pseudoElement: '::view-transition-new(root)' },
    )
  } catch {
    // Skipped transitions still apply the requested theme.
  } finally {
    await transition.finished.catch(() => {})
    if (active === transition) {
      active = undefined
      pendingDark = undefined
      delete root.dataset.themeSwitching
    }
  }
})
</script>

<template>
  <DefaultTheme.Layout>
    <template #home-hero-before><HomeLanding /></template>
  </DefaultTheme.Layout>
</template>
