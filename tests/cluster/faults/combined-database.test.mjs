import assert from 'node:assert/strict';
import test from 'node:test';
import { checkReplacement } from './combined-database.mjs';

test('reusing a database name needs a fresh namespace without the old table', () => {
  const source = { name: 'source', namespaceId: 'a'.repeat(64) };
  const sibling = { name: 'neighbor', namespaceId: 'b'.repeat(64) };
  const next = { name: source.name, namespaceId: 'c'.repeat(64) };
  checkReplacement(source, sibling, next, []);
  const check = (overrides, tables = []) => checkReplacement(source, sibling, { ...next, ...overrides }, tables);
  assert.throws(() => check({ name: 'other' }));
  assert.throws(() => check(source), /deleted namespace/);
  assert.throws(() => check({ namespaceId: sibling.namespaceId }), /sibling namespace/);
  assert.throws(() => check({}, [{ name: 'ledger' }]), /old table/);
});
