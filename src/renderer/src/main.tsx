import { initVelocityBridge } from './bridge'
import { initRendererI18n } from './i18n'

async function bootstrap(): Promise<void> {
  await initVelocityBridge()
  await initRendererI18n(window.velocity.initialState.language)
  await import('./renderApp')
}

void bootstrap()
