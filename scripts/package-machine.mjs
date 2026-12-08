import { copyFileSync, readFileSync, writeFileSync } from 'node:fs';
import ts from 'typescript';

// Bundle the package-local decision logic without adding runtime dependencies.
const source = new URL('../nodes/FetchSandbox/leadIntakeMachine.mjs', import.meta.url);
const destination = new URL('../dist/nodes/FetchSandbox/leadIntakeMachine.js', import.meta.url);
const { outputText } = ts.transpileModule(readFileSync(source, 'utf8'), {
  fileName: 'leadIntakeMachine.ts',
  compilerOptions: { module: ts.ModuleKind.CommonJS, target: ts.ScriptTarget.ES2022 },
});
writeFileSync(destination, outputText);
copyFileSync(
  new URL('../nodes/FetchSandbox/FetchSandbox.node.json', import.meta.url),
  new URL('../dist/nodes/FetchSandbox/FetchSandbox.node.json', import.meta.url),
);
