const { getWorkers } = require('./metrics');

// Filter workers that can handle the job type
function filterEligible(workers, job) {
  const active = workers.filter(w => w.status === 'active');
  if (job.requiresGPU) return active.filter(w => w.hasGPU);
  return active;
}

// Least-load: pick worker with fewest active jobs
function leastLoad(workers) {
  return workers.reduce((best, w) => (w.activeJobs < best.activeJobs ? w : best));
}

// Deadline-aware: among workers that can finish before deadline, pick least loaded
function deadlineAware(workers, job) {
  if (!job.deadlineMs) return leastLoad(workers);
  const now = Date.now();
  const feasible = workers.filter(w => {
    const estimatedFinish = now + job.estimatedDurationMs / Math.max(1, w.gpuUtil || w.cpuUtil || 1);
    return estimatedFinish < job.deadlineMs;
  });
  return feasible.length ? leastLoad(feasible) : leastLoad(workers);
}

async function pickWorker(job) {
  const workers = await getWorkers();
  const eligible = filterEligible(workers, job);
  if (!eligible.length) return null;
  return deadlineAware(eligible, job);
}

module.exports = { pickWorker };
