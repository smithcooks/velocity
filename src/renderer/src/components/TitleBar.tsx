import { Minus, Square, X } from 'lucide-react'
import { TITLE_BAR_HEIGHT } from '../theme'
import { ThemeToggle } from './ThemeToggle'
import { UpdateIndicator } from './UpdateIndicator'

const isMac = window.velocity.platform === 'darwin'

/**
 * Top bar spanning the frameless window's title area. On Windows and Linux,
 * carries custom minimize/maximize/close buttons alongside the Tauri drag region.
 */
export function TitleBar(): React.JSX.Element {
  return (
    <div
      data-tauri-drag-region
      className="fixed inset-x-0 top-0 z-10 flex items-center select-none px-3"
      style={{ height: TITLE_BAR_HEIGHT }}
    >
      <div className="flex flex-1 items-center">
        {!isMac && (
          <span className="font-sans text-[12px] font-medium tracking-[-0.01em] text-[var(--text-secondary)]">
            Velocity
          </span>
        )}
      </div>

      {isMac && (
        <span className="font-sans text-[12px] font-medium tracking-[-0.01em] text-[var(--text-secondary)]">
          Velocity
        </span>
      )}

      <div
        className="flex flex-1 items-center justify-end gap-1.5"
        data-no-drag
      >
        <UpdateIndicator />
        <ThemeToggle />
        {!isMac && (
          <div className="ml-1 flex items-center">
            <button
              type="button"
              aria-label="Minimize window"
              onClick={() => void window.velocity.minimizeWindow()}
              className="flex h-7 w-7 items-center justify-center rounded-[5px] text-[var(--text-secondary)] hover:bg-[var(--bg-hover)] hover:text-foreground"
            >
              <Minus className="size-3.5" />
            </button>
            <button
              type="button"
              aria-label="Maximize window"
              onClick={() => void window.velocity.toggleMaximizeWindow()}
              className="flex h-7 w-7 items-center justify-center rounded-[5px] text-[var(--text-secondary)] hover:bg-[var(--bg-hover)] hover:text-foreground"
            >
              <Square className="size-3" />
            </button>
            <button
              type="button"
              aria-label="Close window"
              onClick={() => void window.velocity.closeWindow()}
              className="flex h-7 w-7 items-center justify-center rounded-[5px] text-[var(--text-secondary)] hover:bg-[var(--color-danger)] hover:text-white"
            >
              <X className="size-3.5" />
            </button>
          </div>
        )}
      </div>
    </div>
  )
}
