import { defineConfig } from 'vite';

/**
 * 私语 2.0 · 栖迟庭 (Siyu 2.0) Vite 构建配置
 * 自动兼容 GitHub Pages 子路径 (/siyu-2.0/)、根域名与 Android 本地 WebView (./)
 */
export default defineConfig({
  base: process.env.VITE_BASE_PATH || './',
  plugins: [
    {
      name: 'strip-dev-importmap-on-build',
      apply: 'build',
      transformIndexHtml(html) {
        return html.replace(/<script type="importmap">[\s\S]*?<\/script>\s*/i, '');
      }
    }
  ],
  build: {
    outDir: 'dist',
    assetsDir: 'assets',
    sourcemap: false,
    target: 'es2020'
  }
});
