const { queueLength } = require('./queue');
const { getWorkers, updateWorker } = require('./metrics');
const { createWorker } = require('./worker');

function broadcast(event, data) {
  try { require('./server').broadcast(event, data); } catch {}
}

const SCALE_UP_THRESHOLD = 3;   // jobs per worker before scaling up
const SCALE_DOWN_THRESHOLD = 0; // idle workers to terminate
const CHECK_INTERVAL = 3000;    // ms
const MAX_WORKERS = 6;
const MIN_WORKERS = 1;

async function autoScale() {
  const [qLen, workers] = await Promise.all([queueLength(), getWorkers()]);
  const active = workers.filter(w => w.status === 'active');
  const count = active.length;

  const jobsPerWorker = count > 0 ? qLen / count : qLen;

  if (jobsPerWorker > SCALE_UP_THRESHOLD && count < MAX_WORKERS) {
    const spawnGPU = qLen > 2; // prefer GPU workers when queue is large
    const newId = await createWorker(spawnGPU);
    broadcast('scale', { action: 'up', workerId: newId, queueLength: qLen, workerCount: count + 1 });
    console.log(`[Scaler] Scaled UP → new worker ${newId} (queue=${qLen}, workers=${count + 1})`);
  } else if (qLen === 0 && count > MIN_WORKERS) {
    // Terminate one idle worker
    const idle = active.find(w => w.activeJobs === 0);
    if (idle) {
      idle.status = 'terminating';
      await updateWorker(idle);
      broadcast('scale', { action: 'down', workerId: idle.id, queueLength: qLen, workerCount: count - 1 });
      console.log(`[Scaler] Scaled DOWN → terminating ${idle.id} (workers=${count - 1})`);
    }
  }
}

function startScaler() {
  setInterval(autoScale, CHECK_INTERVAL);
  console.log('[Scaler] Auto-scaler started');
}

module.exports = { startScaler };
