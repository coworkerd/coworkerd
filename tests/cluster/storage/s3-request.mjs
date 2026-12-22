import { createHash, createHmac } from 'node:crypto';

export const hash = bytes => createHash('sha256').update(bytes).digest('hex');
const hmac = (key, bytes) => createHmac('sha256', key).update(bytes).digest();
const encode = value => encodeURIComponent(value).replace(/[!'()*]/g, char =>
  '%' + char.charCodeAt(0).toString(16).toUpperCase());
const queryString = query => Object.entries(query).sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))
  .map(([key, value]) => `${encode(key)}=${encode(value)}`).join('&');

function signature({ method, path, query, headers, date, payloadHash, secretKey }) {
  const day = date.slice(0, 8);
  const scope = day + '/us-east-1/s3/aws4_request';
  const signed = Object.keys(headers).sort();
  const canonicalHeaders = signed.map(name => `${name}:${headers[name]}\n`).join('');
  const canonical = [method, path, queryString(query), canonicalHeaders, signed.join(';'), payloadHash].join('\n');
  const key = hmac(hmac(hmac(hmac('AWS4' + secretKey, day), 'us-east-1'), 's3'), 'aws4_request');
  return { signed: signed.join(';'), scope,
    digest: hmac(key, ['AWS4-HMAC-SHA256', date, scope, hash(canonical)].join('\n')).toString('hex') };
}

export function requestShape(host, method, key, { credential, query = {}, body = '', condition,
  container = 'coworkerd' } = {}) {
  const path = '/' + container + (key ? '/' + key.split('/').map(encode).join('/') : '');
  const address = host + ':8333';
  const headers = { host: address };
  const date = new Date().toISOString().replace(/[:-]|\.\d{3}/g, '');
  const read = method === 'GET' || method === 'HEAD';
  if (credential && read) {
    query = { ...query, 'X-Amz-Algorithm': 'AWS4-HMAC-SHA256',
      'X-Amz-Credential': credential.accessKey + '/' + date.slice(0, 8) + '/us-east-1/s3/aws4_request',
      'X-Amz-Date': date, 'X-Amz-Expires': '60', 'X-Amz-SignedHeaders': 'host' };
    query['X-Amz-Signature'] = signature({ method, path, query, headers, date, payloadHash: 'UNSIGNED-PAYLOAD',
      secretKey: credential.secretKey }).digest;
  } else if (credential) {
    headers['x-amz-date'] = date;
    headers['x-amz-content-sha256'] = hash(body);
    const signed = signature({ method, path, query, headers, date, payloadHash: headers['x-amz-content-sha256'],
      secretKey: credential.secretKey });
    headers.authorization = `AWS4-HMAC-SHA256 Credential=${credential.accessKey}/${signed.scope}, ` +
      `SignedHeaders=${signed.signed}, Signature=${signed.digest}`;
  }
  // Fixtures can borrow either a node or the deploy identity. The census
  // consumes this unsigned marker before forwarding the signed request.
  if (method === 'PUT' || method === 'POST') headers['x-census-fixture'] = '1';
  // ObjectStore signs only host, payload hash and date on writes. If-Match
  // uses the same shape for the separate, non-product CAS checks.
  if (condition) headers[condition.name] = condition.value;
  if (method === 'PUT') headers['content-length'] = Buffer.byteLength(body);
  const search = queryString(query);
  return { headers, path: path + (search && '?' + search) };
}
