export const COMMAND_CENTER_PAGE_SIZES = [10, 20, 50] as const
export type CommandCenterPageSize = (typeof COMMAND_CENTER_PAGE_SIZES)[number]
export const PAGE_ELLIPSIS = 'ellipsis' as const
export type PageNavigationItem = number | typeof PAGE_ELLIPSIS

export type PaginatedRows<Row> = {
  currentPage: number
  totalPages: number
  pageSize: CommandCenterPageSize
  pageRows: Row[]
}

const normalizePageSize = (pageSize: number): CommandCenterPageSize => {
  return COMMAND_CENTER_PAGE_SIZES.includes(pageSize as CommandCenterPageSize)
    ? pageSize as CommandCenterPageSize
    : 10
}

export function paginateRows<Row>(
  rows: readonly Row[],
  requestedPage: number,
  requestedPageSize: number = 10,
): PaginatedRows<Row> {
  const pageSize = normalizePageSize(requestedPageSize)
  const totalPages = Math.max(1, Math.ceil(rows.length / pageSize))
  const currentPage = Math.min(totalPages, Math.max(1, Math.floor(requestedPage) || 1))
  const start = (currentPage - 1) * pageSize

  return {
    currentPage,
    totalPages,
    pageSize,
    pageRows: rows.slice(start, start + pageSize),
  }
}

export function pageNavigationItems(totalPages: number, currentPage: number): PageNavigationItem[] {
  const safeTotalPages = Math.max(1, Math.floor(totalPages) || 1)
  const safeCurrentPage = Math.min(safeTotalPages, Math.max(1, Math.floor(currentPage) || 1))
  if (safeTotalPages <= 7) {
    return Array.from({ length: safeTotalPages }, (_, index) => index + 1)
  }
  if (safeCurrentPage <= 4) {
    return [1, 2, 3, 4, 5, PAGE_ELLIPSIS, safeTotalPages]
  }
  if (safeCurrentPage >= safeTotalPages - 3) {
    return [1, PAGE_ELLIPSIS, safeTotalPages - 4, safeTotalPages - 3, safeTotalPages - 2, safeTotalPages - 1, safeTotalPages]
  }
  return [1, PAGE_ELLIPSIS, safeCurrentPage - 1, safeCurrentPage, safeCurrentPage + 1, PAGE_ELLIPSIS, safeTotalPages]
}
