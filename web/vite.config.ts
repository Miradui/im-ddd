import { defineConfig } from 'vite';
import react from '@vitejs/plugin-react';
import tailwindcss from '@tailwindcss/vite';

const srcDir = decodeURIComponent(new URL('./src', import.meta.url).pathname);

export default defineConfig({
  plugins: [react(), tailwindcss()],
  resolve: {
    alias: {
      '@': srcDir,
    },
  },
  server: {
    port: 5173,
    proxy: {
      '/api': {
        target: 'http://localhost:8080',
        changeOrigin: true,
      },
      '/ws-gw1': {
        target: 'ws://127.0.0.1:8881',
        ws: true,
        changeOrigin: true,
        rewrite: (path) => path.replace(/^\/ws-gw1/, '/ws'),
      },
      '/ws-gw2': {
        target: 'ws://127.0.0.1:8882',
        ws: true,
        changeOrigin: true,
        rewrite: (path) => path.replace(/^\/ws-gw2/, '/ws'),
      },
    },
  },
});
