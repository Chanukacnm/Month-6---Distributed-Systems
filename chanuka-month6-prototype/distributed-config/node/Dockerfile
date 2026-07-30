# =============================================================================
# distributed-config node image
#
# The service has zero runtime dependencies, so there is no install step and no
# build step: Node 22.18+ strips TypeScript types natively. That keeps the image
# small, the build hermetic (no registry access required) and the attack surface
# minimal.
# =============================================================================
FROM node:22-alpine

# dumb-init reaps zombies and forwards SIGTERM, which is what makes the graceful
# leadership handover on shutdown actually run instead of being SIGKILLed.
RUN apk add --no-cache dumb-init

WORKDIR /app

# Copy only what the runtime needs.
COPY package.json ./
COPY config.yaml ./
COPY src ./src

# Run unprivileged, with a writable data directory for the Raft log.
RUN mkdir -p /data \
    && chown -R node:node /app /data

USER node
ENV NODE_ENV=production \
    DATA_DIR=/data

# 8080 = client REST API, 9080 = internal Raft RPC.
EXPOSE 8080 9080

VOLUME ["/data"]

# Liveness only: a node in a minority partition is unhealthy for traffic but
# must NOT be restarted, because restarting it cannot restore quorum.
HEALTHCHECK --interval=5s --timeout=3s --start-period=5s --retries=3 \
    CMD node -e "fetch('http://127.0.0.1:'+(process.env.API_PORT||8080)+'/health').then(r=>process.exit(r.ok?0:1)).catch(()=>process.exit(1))"

ENTRYPOINT ["dumb-init", "--"]
CMD ["node", "src/index.ts"]
