import express from 'express';
import { createServer as createViteServer } from 'vite';
import { WebSocketServer } from 'ws';
import http from 'http';
import { spawn, ChildProcess } from 'child_process';
import ffmpegPath from 'ffmpeg-static';
import path from 'path';

/** Must not share "/" with Vite HMR — use a dedicated path so upgrades are not mixed. */
const STREAM_WS_PATH = '/stream';

async function startServer() {
  const app = express();
  const server = http.createServer(app);
  const wss = new WebSocketServer({ noServer: true });

  const PORT = 3000;

  app.get('/api/health', (req, res) => {
    res.json({ status: 'ok' });
  });

  wss.on('connection', (ws) => {
    let ffmpegProcess: ChildProcess | null = null;
    let stoppingFfmpeg = false;
    /** Bumps on each `start` so stale encoder exits do not notify the client (avoids duplicate RTMP). */
    let encoderGeneration = 0;

    ws.on('message', (message, isBinary) => {
      if (isBinary) {
        const stdin = ffmpegProcess?.stdin;
        if (!stdin || stdin.destroyed || !stdin.writable) return;
        try {
          stdin.write(message as Buffer);
        } catch {
          /* ffmpeg exited; ignore */
        }
      } else {
        try {
          const data = JSON.parse(message.toString());
          if (data.type === 'start') {
            const streamKey = data.streamKey;
            if (!streamKey) {
              ws.send(JSON.stringify({ type: 'error', message: 'Stream key is required' }));
              return;
            }

            const videoBitrate = data.bitrate ? `${Math.floor(data.bitrate / 1000)}k` : '2500k';
            const framerate = data.fps ? `${data.fps}` : '30';
            const gop = data.fps ? `${data.fps * 2}` : '60';

            const rtmpUrl = `rtmp://a.rtmp.youtube.com/live2/${streamKey}`;
            
            if (!ffmpegPath) {
              ws.send(JSON.stringify({ type: 'error', message: 'ffmpeg not found' }));
              return;
            }

            encoderGeneration += 1;
            const spawnGen = encoderGeneration;

            const spawnEncoder = () => {
              stoppingFfmpeg = false;
              const child = spawn(ffmpegPath, [
                '-i', '-',
                '-c:v', 'libx264',
                '-preset', 'ultrafast',
                '-tune', 'zerolatency',
                '-b:v', videoBitrate,
                '-maxrate', videoBitrate,
                '-bufsize', `${Math.floor((data.bitrate || 2500000) / 500)}k`,
                '-r', framerate,
                '-g', gop,
                '-c:a', 'aac',
                '-ar', '44100',
                '-b:a', '128k',
                '-avoid_negative_ts', 'make_zero',
                '-fflags', '+genpts+discardcorrupt',
                '-f', 'flv',
                rtmpUrl
              ]);
              ffmpegProcess = child;

              child.stdin?.on('error', (err: NodeJS.ErrnoException) => {
                if (err.code === 'EPIPE' || err.code === 'EOF' || err.syscall === 'write') return;
                console.error('ffmpeg stdin:', err.message);
              });

              let ffmpegErrorLog = '';
              child.stderr?.on('data', (data) => {
                const str = data.toString();
                console.log(`ffmpeg stderr: ${str}`);
                ffmpegErrorLog += str;
                if (ffmpegErrorLog.length > 1000) {
                  ffmpegErrorLog = ffmpegErrorLog.slice(-1000);
                }
              });

              child.on('close', (code, signal) => {
                console.log(`ffmpeg process exited with code ${code} signal ${signal ?? ''}`);
                if (spawnGen !== encoderGeneration) {
                  return;
                }
                ffmpegProcess = null;
                if (ws.readyState !== ws.OPEN) return;
                if (stoppingFfmpeg) {
                  stoppingFfmpeg = false;
                  ws.send(JSON.stringify({ type: 'stopped' }));
                  return;
                }
                const okExit = code === 0 || code === 255;
                if (okExit) {
                  ws.send(JSON.stringify({ type: 'stopped' }));
                  return;
                }
                let errorMessage = 'Streaming process exited unexpectedly.';
                if (ffmpegErrorLog.includes('Input/output error') || ffmpegErrorLog.includes('Connection reset') || ffmpegErrorLog.includes('Server error')) {
                  errorMessage = 'Failed to connect to YouTube. Please verify your Stream Key.';
                } else if (ffmpegErrorLog.includes('Broken pipe')) {
                  errorMessage = 'Connection to YouTube was lost.';
                }
                ws.send(JSON.stringify({ type: 'error', message: errorMessage }));
              });

              ws.send(JSON.stringify({ type: 'started' }));
            };

            if (ffmpegProcess) {
              const previous = ffmpegProcess;
              previous.kill('SIGINT');
              const t = setTimeout(() => {
                previous.kill('SIGKILL');
              }, 8000);
              previous.once('close', () => {
                clearTimeout(t);
                if (spawnGen === encoderGeneration) {
                  spawnEncoder();
                }
              });
              return;
            }

            spawnEncoder();
          } else if (data.type === 'stop') {
            if (ffmpegProcess) {
              stoppingFfmpeg = true;
              ffmpegProcess.kill('SIGINT');
              ffmpegProcess = null;
            }
          }
        } catch (e) {
          console.error('Error parsing message', e);
        }
      }
    });

    ws.on('close', () => {
      if (ffmpegProcess) {
        stoppingFfmpeg = true;
        ffmpegProcess.kill('SIGINT');
      }
    });
  });

  if (process.env.NODE_ENV !== 'production') {
    const vite = await createViteServer({
      server: {
        middlewareMode: true,
        hmr: { server },
      },
      appType: 'spa',
    });
    app.use(vite.middlewares);
  } else {
    const distPath = path.join(process.cwd(), 'dist');
    app.use(express.static(distPath));
    app.get('*', (req, res) => {
      res.sendFile(path.join(distPath, 'index.html'));
    });
  }

  server.on('upgrade', (req, socket, head) => {
    let pathname: string;
    try {
      pathname = new URL(req.url ?? '/', `http://${req.headers.host ?? 'localhost'}`).pathname;
    } catch {
      socket.destroy();
      return;
    }
    if (pathname !== STREAM_WS_PATH) {
      return;
    }
    wss.handleUpgrade(req, socket, head, (ws) => {
      wss.emit('connection', ws, req);
    });
  });

  wss.on('error', (err) => {
    console.error('Stream WebSocket server error:', err.message);
  });

  server.listen(PORT, '0.0.0.0', () => {
    console.log(`Server running on http://localhost:${PORT}`);
  });
  server.on('error', (err: NodeJS.ErrnoException) => {
    if (err.code === 'EADDRINUSE') {
      console.error(`Port ${PORT} is already in use. Stop the other process or set PORT in the environment.`);
    } else {
      console.error(err);
    }
    process.exit(1);
  });
}

startServer();
