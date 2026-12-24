// Resolve identifiers without executing the adapter, Workers or their imports.
import ts from 'typescript';
import { readFileSync, readdirSync } from 'node:fs';
import { relative } from 'node:path';

const command = 'cli/bin/cowctl.mjs', adapter = 'cli/adapter.mjs', platform = 'runtime/platform.js';
const modules = [adapter, ...readdirSync('runtime').filter(f => f.endsWith('.js')).map(f => 'runtime/' + f)];
const program = ts.createProgram([command, ...modules], {
  allowJs: true, noEmit: true, target: ts.ScriptTarget.ESNext, moduleResolution: ts.ModuleResolutionKind.Bundler,
  module: ts.ModuleKind.ESNext, types: [],
});
if (program.getSyntacticDiagnostics().length) throw Error('could not parse the production modules');
const checker = program.getTypeChecker();
const exportsOf = file => new Map(checker.getExportsOfModule(program.getSourceFile(file).symbol)
  .map(symbol => [symbol.name, symbol]));
const cli = exportsOf(adapter);
const used = new Set();

// cowctl loads the adapter lazily, using both destructuring and a namespace.
function loadsAdapter(decl) {
  if (!decl || !ts.isVariableDeclaration(decl) || !decl.initializer) return false;
  let expr = decl.initializer;
  if (ts.isAwaitExpression(expr)) expr = expr.expression;
  if (ts.isCallExpression(expr) && ts.isPropertyAccessExpression(expr.expression) &&
      expr.expression.name.text === 'catch') expr = expr.expression.expression;
  if (!ts.isCallExpression(expr) || expr.expression.kind !== ts.SyntaxKind.ImportKeyword) return false;
  const arg = expr.arguments[0];
  if (ts.isStringLiteral(arg)) return arg.text === '../adapter.mjs';
  const url = checker.getSymbolAtLocation(ts.isPropertyAccessExpression(arg) ? arg.expression : arg)?.valueDeclaration;
  return url?.initializer?.arguments?.[0]?.text === '../adapter.mjs';
}

function follow(symbol) {
  if (!symbol || used.has(symbol)) return;
  used.add(symbol);
  if (symbol.flags & ts.SymbolFlags.Alias) return follow(checker.getAliasedSymbol(symbol));
  const d = symbol.valueDeclaration;
  // Importing a namespace does not make every declaration in its file live.
  if (!d || ts.isSourceFile(d) || ![command, ...modules].includes(relative('.', d.getSourceFile().fileName))) return;
  if (ts.isBindingElement(d) && loadsAdapter(d.parent.parent)) follow(cli.get((d.propertyName ?? d.name).text));
  ts.forEachChild(d, visit);
}

function visit(node) {
  if (ts.isShorthandPropertyAssignment(node)) follow(checker.getShorthandAssignmentValueSymbol(node));
  if (ts.isPropertyAccessExpression(node)) {
    follow(checker.getSymbolAtLocation(node.name));
    if (ts.isIdentifier(node.expression) && loadsAdapter(checker.getSymbolAtLocation(node.expression)?.valueDeclaration))
      follow(cli.get(node.name.text));
  }
  if (ts.isIdentifier(node) && node.parent.name !== node) follow(checker.getSymbolAtLocation(node));
  ts.forEachChild(node, visit);
}

// Entry points are the two commands' top-level statements and the classes
// selected by the node from the embedded platform module.
for (const root of [command, adapter]) {
  for (const s of program.getSourceFile(root).statements) {
    if (!ts.isDeclarationStatement(s) && !ts.isVariableStatement(s)) visit(s);
  }
}
const bindings = readFileSync('node/main.c++', 'utf8').replace(/\/\/.*|\/\*[^]*?\*\//g, '');
for (const [, name] of bindings.matchAll(/PlatformClassRef\s*\{\s*platformDefinitions\.product\.name\s*,\s*"(\w+)"/g)) {
  follow(exportsOf(platform).get(name));
}
for (const file of modules) {
  for (const [name, symbol] of exportsOf(file)) {
    const decl = symbol.declarations[0];
    const pos = decl.getSourceFile().getLineAndCharacterOfPosition(decl.getStart());
    console.log(JSON.stringify([file, pos.line + 1, pos.character + 1, name, used.has(symbol)]));
  }
}
