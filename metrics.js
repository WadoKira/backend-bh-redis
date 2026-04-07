const { redis } = require('./queue');

const WORKERS_KEY = 'workers';

async function registerWorker(worker) {
  await redis.hset(WORKERS_KEY, worker.id, JSON.stringify(worker));
}

async function updateWorker(worker) {
  await redis.hset(WORKERS_KEY, worker.id, JSON.stringify(worker));
}

async function removeWorker(id) {
  await redis.hdel(WORKERS_KEY, id);
}

async function getWorkers() {
  const all = await redis.hgetall(WORKERS_KEY);
  if (!all) return [];
  return Object.values(all).map(v => JSON.parse(v));
}

async function getWorker(id) {
  const raw = await redis.hget(WORKERS_KEY, id);
  return raw ? JSON.parse(raw) : null;
}

module.exports = { registerWorker, updateWorker, removeWorker, getWorkers, getWorker };
