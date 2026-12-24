// Each bundle imports just one driver. Only the fixture supplies destinations.
import { query } from './client.mjs';

async function check(env, tls, caller) {
  const { value, encrypted } = await query(env, tls);
  if (value !== 42 || encrypted !== tls) throw new Error('Unexpected reply or transport');
  return Response.json({ caller, value, encrypted });
}

export class Probe {
  constructor(ctx, env) {
    this.env = env;
  }

  fetch(request) {
    return check(this.env, new URL(request.url).pathname === '/tls', 'object');
  }
}

async function dispatch(request, env) {
  const path = new URL(request.url).pathname;
  // The default Coworkerd route includes the tenant and Worker name.
  const match = /\/(worker|object)\/(plain|tls)$/.exec(path);
  if (!match) return new Response('Unknown test', { status: 404 });
  if (match[1] === 'object') {
    const id = env.PROBE.idFromName('tcp');
    return env.PROBE.get(id).fetch('https://probe/' + match[2]);
  }
  return check(env, match[2] === 'tls', 'worker');
}

export default {
  fetch: dispatch,

  async test(controller, env) {
    for (const caller of ['worker', 'object']) {
      for (const mode of ['plain', 'tls']) {
        const response = await dispatch(new Request(`https://fixture/tcp/client/${caller}/${mode}`), env);
        const result = await response.json();
        if (result.caller !== caller || result.value !== 42 || result.encrypted !== (mode === 'tls')) {
          throw new Error('Unexpected client result');
        }
        console.log(caller, mode, result);
      }
    }
  },
};
