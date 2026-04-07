const { v4: uuidv4 } = require('uuid');
const { dequeue, updateJob } = require('./queue');
const { registerWorker, updateWorker, removeWorker, getWorker } = require('./metrics');
const { pickWorker } = require('./scheduler');

function broadcast(event, data) {
  try { require('./server').broadcast(event, data); } catch {}
}

const POLL_INTERVAL = 1000; // ms

async function createWorker(hasGPU = false) {
  const id = `worker-${uuidv4().slice(0, 8)}`;
  const worker = { id, hasGPU, status: 'active', activeJobs: 0, cpuUtil: 0, gpuUtil: 0 };
  await registerWorker(worker);
  broadcast('worker', worker);
  console.log(`[Worker] ${id} started (GPU=${hasGPU})`);

  const interval = setInterval(async () => {
    const current = await getWorker(id);
    if (!current || current.status === 'terminating') {
      clearInterval(interval);
      await removeWorker(id);
      broadcast('worker_removed', { id });
      console.log(`[Worker] ${id} terminated`);
      return;
    }

    const job = await dequeue();
    if (!job) return;

    // Check this worker was actually assigned (scheduler picks, worker confirms)
    const assigned = await pickWorker(job);
    if (!assigned || assigned.id !== id) {
      // Re-queue if not for us (simple re-enqueue for demo)
      const { enqueue } = require('./queue');
      await enqueue(job);
      return;
    }

    current.activeJobs++;
    current.cpuUtil = Math.min(1, current.activeJobs * 0.3);
    current.gpuUtil = current.hasGPU ? Math.min(1, current.activeJobs * 0.4) : 0;
    await updateWorker(current);

    job.status = 'running';
    job.workerId = id;
    job.startedAt = Date.now();
    await updateJob(job);
    broadcast('job', job);
    console.log(`[Worker] ${id} processing job ${job.id} (epochs=${job.epochs})`);

    // Simulate training duration
    const duration = (job.epochs || 10) * 100;
    setTimeout(async () => {
      job.status = 'completed';
      job.completedAt = Date.now();
      await updateJob(job);
      broadcast('job', job);

      const w = await getWorker(id);
      if (w) {
        w.activeJobs = Math.max(0, w.activeJobs - 1);
        w.cpuUtil = Math.min(1, w.activeJobs * 0.3);
        w.gpuUtil = w.hasGPU ? Math.min(1, w.activeJobs * 0.4) : 0;
        await updateWorker(w);
        broadcast('worker', w);
      }
      console.log(`[Worker] ${id} completed job ${job.id}`);
    }, duration);
  }, POLL_INTERVAL);

  return id;
}

module.exports = { createWorker };
