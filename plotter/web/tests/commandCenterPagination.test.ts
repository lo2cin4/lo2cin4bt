import { strict as assert } from 'node:assert'
import { PAGE_ELLIPSIS, pageNavigationItems, paginateRows } from '../src/pages/commandCenterPagination.ts'

const rows = Array.from({ length: 51 }, (_, index) => ({ id: index + 1 }))

const defaultPage = paginateRows(rows, 1, 10)
assert.equal(defaultPage.pageSize, 10)
assert.equal(defaultPage.totalPages, 6)
assert.deepEqual(defaultPage.pageRows.map((row) => row.id), [1, 2, 3, 4, 5, 6, 7, 8, 9, 10])

const thirdPage = paginateRows(rows, 3, 10)
assert.equal(thirdPage.currentPage, 3)
assert.deepEqual(thirdPage.pageRows.map((row) => row.id), [21, 22, 23, 24, 25, 26, 27, 28, 29, 30])

const changedPageSize = paginateRows(rows, 1, 20)
assert.equal(changedPageSize.totalPages, 3)
assert.deepEqual(changedPageSize.pageRows.map((row) => row.id), Array.from({ length: 20 }, (_, index) => index + 1))

const clampedPage = paginateRows(rows, 99, 50)
assert.equal(clampedPage.currentPage, 2)
assert.deepEqual(clampedPage.pageRows.map((row) => row.id), [51])

const emptyPage = paginateRows([], 4, 10)
assert.equal(emptyPage.currentPage, 1)
assert.equal(emptyPage.totalPages, 1)
assert.deepEqual(emptyPage.pageRows, [])

assert.deepEqual(pageNavigationItems(6, 3), [1, 2, 3, 4, 5, 6])
assert.deepEqual(pageNavigationItems(400, 1), [1, 2, 3, 4, 5, PAGE_ELLIPSIS, 400])
assert.deepEqual(pageNavigationItems(400, 200), [1, PAGE_ELLIPSIS, 199, 200, 201, PAGE_ELLIPSIS, 400])
assert.deepEqual(pageNavigationItems(400, 400), [1, PAGE_ELLIPSIS, 396, 397, 398, 399, 400])
assert.ok(pageNavigationItems(400, 2).includes(2))
assert.ok(pageNavigationItems(400, 200).length <= 7)
