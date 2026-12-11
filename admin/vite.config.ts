import { defineConfig } from 'vite';
import react from '@vitejs/plugin-react';

// 面板默认同源访问网关；若开发时需要连远程网关，在 UI 顶部直接填网关地址即可（CORS 需网关侧放行），
// 或者在这里加 server.proxy 把 /admin 代理到真实网关。
export default defineConfig({
  plugins: [react()],
  build: {
    outDir: 'dist',
  },
});
