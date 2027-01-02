import { spawnSync } from 'node:child_process'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { fileURLToPath } from 'node:url'

const adminUiDir = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..')
const outDir = fs.mkdtempSync(path.join(os.tmpdir(), 'linlang-admin-tests-'))

function collectTestFiles(dir) {
  if (!fs.existsSync(dir)) return []
  const found = []
  for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
    const fullPath = path.join(dir, entry.name)
    if (entry.isDirectory()) {
      found.push(...collectTestFiles(fullPath))
    } else if (entry.isFile() && entry.name.endsWith('.test.js')) {
      found.push(fullPath)
    }
  }
  return found
}

function runTests() {
  // Emit compiled ES modules into an isolated temp directory while running full strict type checks.
  const tscBin = path.join(adminUiDir, 'node_modules', '.bin', 'tsc')
  const compile = spawnSync(tscBin, ['-p', 'tsconfig.test.json', '--outDir', outDir], {
    cwd: adminUiDir,
    stdio: 'inherit',
  })
  if (compile.status !== 0) {
    return compile.status ?? 1
  }

  fs.writeFileSync(path.join(outDir, 'package.json'), JSON.stringify({ type: 'module' }))
  const testFiles = [
    ...collectTestFiles(path.join(outDir, 'tests')),
    ...collectTestFiles(path.join(outDir, 'src')),
  ].sort()

  if (testFiles.length === 0) {
    console.error('No compiled test files found')
    return 1
  }

  const run = spawnSync(
    process.execPath,
    ['--test', ...testFiles],
    { cwd: adminUiDir, stdio: 'inherit' },
  )
  return run.status ?? 1
}

try {
  process.exitCode = runTests()
} finally {
  fs.rmSync(outDir, { recursive: true, force: true })
}
