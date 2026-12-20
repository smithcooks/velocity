/// <reference types="vite/client" />
import type { VelocityApi } from './bridge'

declare global {
  interface Window {
    velocity: VelocityApi
  }
}

export {}
