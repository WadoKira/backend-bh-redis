const express = require('express');
const path = require('path');
const { v4: uuidv4 } = require('uuid');
const { enqueue, getJob, queueLength } = require('./queue');
const { getWorkers } = require('./metrics');
const { createWorker } = require('./worker');
const { startScaler } = require('./scaler');

const app = express();
app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));

// SSE clients
const sseClients = new Set();

function broadcast(event, data) {
  const msg = `event: ${event}\ndata: ${JSON.stringify(data)}\n\n`;
  sseClients.forEach(res => res.write(msg));
}

app.get('/events', (req, res) => {
  res.setHeader('Content-Type', 'text/event-stream');
  res.setHeader('Cache-Control', 'no-cache');
  res.setHeader('Connection', 'keep-alive');
  res.flushHeaders();
  sseClients.add(res);
  req.on('close', () => sseClients.delete(res));
});

module.exports.broadcast = broadcast;

// Submit a training job
app.post('/jobs', async (req, res) => {
  const { dataset, epochs = 10, requiresGPU = false, deadlineMs, estimatedDurationMs } = req.body;
  if (!dataset) return res.status(400).json({ error: 'dataset is required' });

  const job = {
    id: uuidv4(),
    dataset,
    epochs,
    requiresGPU,
    deadlineMs: deadlineMs || null,
    estimatedDurationMs: estimatedDurationMs || epochs * 100,
    status: 'queued',
    createdAt: Date.now(),
  };

  await enqueue(job);
  broadcast('job', job);
  console.log(`[API] Job queued: ${job.id} (epochs=${epochs}, GPU=${requiresGPU})`);
  res.status(202).json({ jobId: job.id, status: 'queued' });
});

// Get job status
app.get('/jobs/:id', async (req, res) => {
  const job = await getJob(req.params.id);
  if (!job) return res.status(404).json({ error: 'Job not found' });
  res.json(job);
});

// Dashboard: queue depth + worker states
app.get('/dashboard', async (req, res) => {
  const [qLen, workers] = await Promise.all([queueLength(), getWorkers()]);
  res.json({ queueLength: qLen, workers });
});

async function start() {
  // Seed initial workers
  await createWorker(true);  // GPU worker
  await createWorker(false); // CPU worker

  startScaler();

  app.listen(3000, () => console.log('[API] Server running on http://localhost:3000'));
}

start();
