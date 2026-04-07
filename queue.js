const Redis = require('ioredis');

const redis = new Redis({ host: 'localhost', port: 6379 });

const QUEUE_KEY = 'job:queue';
const JOB_PREFIX = 'job:';

async function enqueue(job) {
  await redis.set(`${JOB_PREFIX}${job.id}`, JSON.stringify(job));
  await redis.rpush(QUEUE_KEY, job.id);
}

async function dequeue() {
  const id = await redis.lpop(QUEUE_KEY);
  if (!id) return null;
  const raw = await redis.get(`${JOB_PREFIX}${id}`);
  return raw ? JSON.parse(raw) : null;
}

async function queueLength() {
  return redis.llen(QUEUE_KEY);
}

async function updateJob(job) {
  await redis.set(`${JOB_PREFIX}${job.id}`, JSON.stringify(job));
}

async function getJob(id) {
  const raw = await redis.get(`${JOB_PREFIX}${id}`);
  return raw ? JSON.parse(raw) : null;
}

module.exports = { redis, enqueue, dequeue, queueLength, updateJob, getJob };
