export default {
  fetch(request, env) {
    const origins = env.ALLOWED_ORIGINS;
    if (!Array.isArray(origins) || !origins.every(origin => {
      if (typeof origin !== 'string') return false;
      try {
        const url = new URL(origin);
        return ['http:', 'https:'].includes(url.protocol) && url.origin === origin;
      } catch { return false; }
    })) return new Response('Invalid outbound policy configuration', {status: 500});

    if (!origins.includes(new URL(request.url).origin)) {
      return new Response('Destination is not allowed', {status: 403});
    }
    // Return redirects to the caller so its next hop enters this policy again.
    return fetch(new Request(request, {redirect: 'manual'}));
  },
};
