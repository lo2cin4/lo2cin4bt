export function formatTwoDecimals(value: number | null | undefined, percent?: boolean, minimumFractionDigits?: number, locale?: string): string
export function toFiniteNumber(value: unknown): number | null
export function compareNullable(a: unknown, b: unknown, dir?: 'asc' | 'desc'): number
export function escapePlotlyText(value: unknown): string
export function safeIsoString(value: unknown): string | null
export function safeUtcString(value: unknown, fallback?: string): string
export function parseNumericFilterInput(raw: string): number | null
export function passesNumericMinFilter(value: unknown, rawThreshold: string, divisor?: number): boolean
export function shouldFetchSectionPage(page: number, pageSize: number, initialEmbeddedLimit?: number): boolean
