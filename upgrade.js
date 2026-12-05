import esMain from 'es-main'
import { upgradeAll } from './timestamp.js'

const main = async () => {
  const dir = process.argv[2]
  if (!dir) {
    throw new Error('usage: node upgrade.js <directory>')
  }
  await upgradeAll(dir)
}

if (esMain(import.meta)) {
  main().catch((err) => {
    console.error(err)
    process.exitCode = 1
  })
}
