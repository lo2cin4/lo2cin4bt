import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import { runInNewContext } from 'node:vm'
import ts from 'typescript'

test('Run Center preserves a JSON filename in Traditional Chinese', () => {
  const source = readFileSync(new URL('../src/pages/RunCenterPage.tsx', import.meta.url), 'utf8')
  const ast = ts.createSourceFile('RunCenterPage.tsx', source, ts.ScriptTarget.Latest, true, ts.ScriptKind.TSX)
  const table = ast.statements.find(node => ts.isVariableStatement(node) &&
    node.declarationList.declarations.some(entry => entry.name.getText(ast) === 'zhLabelReplacements'))
  const formatter = ast.statements.find(node => ts.isFunctionDeclaration(node) &&
    node.name?.text === 'formatRunCenterLabel')
  assert.ok(table && formatter)
  const executable = ts.transpileModule([table.getText(ast), formatter.getText(ast)].join('\n'), {
    compilerOptions: { target: ts.ScriptTarget.ES2020 },
  }).outputText
  const format = runInNewContext(executable + '\nformatRunCenterLabel')
  assert.equal(format('wfa-run-qqq.json', 'zh-Hant'), 'wfa-run-qqq.json')
  assert.equal(format('daily run', 'zh-Hant'), 'daily \u57f7\u884c')
})

