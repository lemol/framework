import { type PrimitiveTokens, defineTheme } from "@lemol/ui/design";
import type { ComponentTokenName } from "@lemol/ui/remix";

/**
 * A survey sheet: a cool pale ground, blue-black ink, and the legend colours
 * of a geological map doing the jobs a model's colours do. The legend itself
 * — one hue per kind of thing, one hatch per state — is declared in
 * `styles.ts`, since it is this app's and not the token contract's.
 *
 * Colours are OKLCH so the light and dark sheets are the same hues at other
 * lightnesses, and every neutral leans toward the ink's own blue.
 */
const base: PrimitiveTokens = {
	"scheme-mode": "light",

	canvas: "oklch(0.962 0.008 205)",
	surface: "oklch(0.985 0.005 205)",
	"surface-raised": "oklch(0.995 0.003 205)",
	"surface-hover": "oklch(0.936 0.013 205)",
	"surface-active": "oklch(0.905 0.018 205)",
	hairline: "oklch(0.875 0.015 210)",
	"hairline-strong": "oklch(0.74 0.022 215)",
	ink: "oklch(0.235 0.032 238)",
	"ink-muted": "oklch(0.4 0.032 232)",
	"ink-subtle": "oklch(0.5 0.028 228)",
	"ink-inverse": "oklch(0.975 0.008 205)",
	scrim: "oklch(0.235 0.032 238 / 0.45)",
	// Not the accent: the ring has to read on an accent-filled control.
	focus: "oklch(0.52 0.23 292)",

	accent: "oklch(0.4 0.085 222)",
	"accent-hover": "oklch(0.34 0.08 222)",
	"accent-ink": "oklch(0.985 0.008 205)",
	"accent-subtle": "oklch(0.925 0.03 222)",
	"accent-border": "oklch(0.78 0.06 222)",
	link: "oklch(0.4 0.12 250)",
	"link-hover": "oklch(0.31 0.12 250)",

	success: "oklch(0.44 0.11 152)",
	"success-ink": "oklch(0.985 0.01 152)",
	"success-subtle": "oklch(0.94 0.035 152)",
	"success-border": "oklch(0.8 0.07 152)",
	warning: "oklch(0.47 0.105 72)",
	"warning-ink": "oklch(0.985 0.01 72)",
	"warning-subtle": "oklch(0.945 0.045 82)",
	"warning-border": "oklch(0.82 0.09 78)",
	danger: "oklch(0.46 0.155 30)",
	"danger-hover": "oklch(0.39 0.14 30)",
	"danger-ink": "oklch(0.985 0.01 30)",
	"danger-subtle": "oklch(0.94 0.03 30)",
	"danger-border": "oklch(0.8 0.075 30)",
	info: "oklch(0.44 0.1 248)",
	"info-ink": "oklch(0.985 0.01 248)",
	"info-subtle": "oklch(0.94 0.03 248)",
	"info-border": "oklch(0.8 0.065 248)",

	"sp-0": "0px",
	"sp-1": "4px",
	"sp-2": "8px",
	"sp-3": "12px",
	"sp-4": "16px",
	"sp-5": "20px",
	"sp-6": "24px",
	"sp-8": "32px",
	"sp-10": "40px",
	"sp-12": "48px",
	"sp-16": "64px",
	"sp-24": "96px",

	// A printed sheet is crisp: corners are barely eased.
	"r-xs": "1px",
	"r-sm": "2px",
	"r-md": "3px",
	"r-lg": "4px",
	"r-xl": "6px",
	"r-pill": "9999px",

	"font-sans": '"Archivo", ui-sans-serif, system-ui, sans-serif',
	"font-mono":
		'ui-monospace, SFMono-Regular, Menlo, Consolas, "Liberation Mono", monospace',
	// One tight scale. Rank is carried by weight, width and rule before size.
	"fs-2xs": "0.6875rem",
	"fs-xs": "0.75rem",
	"fs-sm": "0.8125rem",
	"fs-md": "0.875rem",
	"fs-lg": "1rem",
	"fs-xl": "1.1875rem",
	"fs-2xl": "1.4375rem",
	"fs-3xl": "1.75rem",
	"lh-tight": "1.15",
	"lh-snug": "1.3",
	"lh-base": "1.5",
	"lh-relaxed": "1.7",
	"tr-tight": "-0.012em",
	"tr-normal": "0em",
	"tr-wide": "0.02em",
	"tr-wider": "0.07em",
	"fw-regular": "400",
	"fw-medium": "500",
	"fw-semibold": "600",
	"fw-bold": "700",

	"dur-instant": "80ms",
	"dur-fast": "140ms",
	"dur-base": "220ms",
	"dur-slow": "380ms",
	"ease-out-quad": "cubic-bezier(0.25, 0.46, 0.45, 0.94)",
	"ease-spring": "cubic-bezier(0.22, 1, 0.36, 1)",
	"ease-in-out-smooth": "cubic-bezier(0.4, 0, 0.2, 1)",

	"control-h": "32px",
	"control-h-sm": "26px",
	"row-h": "34px",
	"row-pad-y": "7px",
	"page-max": "96rem",
	"overlay-max": "34rem",
	gutter: "24px",

	"shadow-sm": "0 1px 2px oklch(0.235 0.032 238 / 0.08)",
	"shadow-md": "0 4px 14px oklch(0.235 0.032 238 / 0.1)",
	"shadow-lg": "0 16px 40px oklch(0.235 0.032 238 / 0.16)",
	"focus-ring": "2px solid var(--focus)",
	"focus-ring-offset": "2px",
};

/** The same sheet read at night: the hues hold, the lightness turns over. */
const dark: Partial<PrimitiveTokens> = {
	"scheme-mode": "dark",

	canvas: "oklch(0.2 0.018 232)",
	surface: "oklch(0.232 0.02 232)",
	"surface-raised": "oklch(0.265 0.022 232)",
	"surface-hover": "oklch(0.285 0.024 232)",
	"surface-active": "oklch(0.32 0.026 232)",
	hairline: "oklch(0.315 0.024 230)",
	"hairline-strong": "oklch(0.43 0.028 228)",
	ink: "oklch(0.935 0.012 212)",
	"ink-muted": "oklch(0.78 0.02 218)",
	"ink-subtle": "oklch(0.66 0.022 222)",
	"ink-inverse": "oklch(0.2 0.018 232)",
	scrim: "oklch(0.1 0.02 232 / 0.65)",
	focus: "oklch(0.74 0.16 292)",

	accent: "oklch(0.72 0.09 215)",
	"accent-hover": "oklch(0.79 0.09 215)",
	"accent-ink": "oklch(0.18 0.03 225)",
	"accent-subtle": "oklch(0.28 0.04 220)",
	"accent-border": "oklch(0.44 0.065 218)",
	link: "oklch(0.76 0.1 245)",
	"link-hover": "oklch(0.84 0.09 245)",

	success: "oklch(0.72 0.12 152)",
	"success-ink": "oklch(0.17 0.03 152)",
	"success-subtle": "oklch(0.27 0.04 152)",
	"success-border": "oklch(0.42 0.07 152)",
	warning: "oklch(0.78 0.12 80)",
	"warning-ink": "oklch(0.18 0.03 80)",
	"warning-subtle": "oklch(0.28 0.04 78)",
	"warning-border": "oklch(0.44 0.07 78)",
	danger: "oklch(0.7 0.14 32)",
	"danger-hover": "oklch(0.77 0.13 32)",
	"danger-ink": "oklch(0.17 0.03 30)",
	"danger-subtle": "oklch(0.27 0.045 30)",
	"danger-border": "oklch(0.43 0.085 30)",
	info: "oklch(0.72 0.1 246)",
	"info-ink": "oklch(0.17 0.03 246)",
	"info-subtle": "oklch(0.27 0.04 246)",
	"info-border": "oklch(0.43 0.07 246)",

	"shadow-sm": "0 1px 2px oklch(0 0 0 / 0.4)",
	"shadow-md": "0 4px 14px oklch(0 0 0 / 0.45)",
	"shadow-lg": "0 16px 40px oklch(0 0 0 / 0.55)",
};

export const inspectorTheme = defineTheme<ComponentTokenName>({
	base: {
		...base,
		"ui-btn-radius": "var(--r-md)",
	},
	dark,
	compact: {
		"control-h": "28px",
		"control-h-sm": "22px",
		"row-h": "28px",
		"row-pad-y": "4px",
	},
	touch: {
		"control-h": "44px",
		"control-h-sm": "40px",
		"row-h": "44px",
	},
});
