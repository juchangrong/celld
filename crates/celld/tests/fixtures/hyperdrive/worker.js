// Fixture for the hyperdrive binding: reports env.DB and dials it.
import { connect } from 'cloudflare:sockets';

export default {
  async fetch(req, env) {
    const path = new URL(req.url).pathname;
    if (path === '/health') return new Response('ok');
    if (path === '/binding') {
      return Response.json({
        frozen: Object.isFrozen(env.DB),
        keys: Object.keys(env.DB).sort(),
        ...env.DB,
      });
    }
    if (path === '/dial') {
      const socket = connect({ hostname: env.DB.host, port: env.DB.port });
      const writer = socket.writable.getWriter();
      await writer.write(new TextEncoder().encode('ping'));
      const { value } = await socket.readable.getReader().read();
      await socket.close();
      return new Response(new TextDecoder().decode(value));
    }
    return new Response('not found', { status: 404 });
  },
};
