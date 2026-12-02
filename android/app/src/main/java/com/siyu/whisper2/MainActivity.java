package com.siyu.whisper2;

import android.Manifest;
import android.annotation.SuppressLint;
import android.app.Activity;
import android.content.ClipData;
import android.content.ClipboardManager;
import android.content.Context;
import android.content.Intent;
import android.content.pm.PackageManager;
import android.graphics.Color;
import android.net.Uri;
import android.os.Build;
import android.os.Bundle;
import android.view.View;
import android.view.Window;
import android.view.WindowManager;
import android.webkit.CookieManager;
import android.webkit.JavascriptInterface;
import android.webkit.PermissionRequest;
import android.webkit.ValueCallback;
import android.webkit.WebChromeClient;
import android.webkit.WebResourceRequest;
import android.webkit.WebResourceResponse;
import android.webkit.WebSettings;
import android.webkit.WebStorage;
import android.webkit.WebView;
import android.webkit.WebViewClient;

import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.List;

/**
 * 私语 2.0 · 栖迟庭 (Siyu 2.0) Android 原生容器 Activity
 * 升级特性：
 * 1. 独立包名 com.siyu.whisper2 与独立虚拟安全源 https://siyu2.app.local
 * 2. 支持硬件级防截屏/防录屏开关 (WindowManager.LayoutParams.FLAG_SECURE)
 * 3. 原生剪贴板读写与 WebRTC 1080P 摄像头/麦克风动态授权
 * 4. 销毁时彻底擦除 WebStorage / Cookie / 内存缓存
 */
public class MainActivity extends Activity {

    private static final String VIRTUAL_ORIGIN = "https://siyu2.app.local";
    private static final String BASE_ENTRY_URL = VIRTUAL_ORIGIN + "/index.html";
    private static final int REQ_WEBRTC_PERMISSIONS = 2001;
    private static final int REQ_FILE_CHOOSER = 2002;

    private WebView webView;
    private PermissionRequest pendingWebPermissionRequest;
    private ValueCallback<Uri[]> pendingFilePathCallback;

    @SuppressLint({"SetJavaScriptEnabled", "AddJavascriptInterface"})
    @Override
    protected void onCreate(Bundle savedInstanceState) {
        super.onCreate(savedInstanceState);
        configureImmersiveStatusBar();

        webView = new WebView(this);
        webView.setBackgroundColor(Color.parseColor("#ECEAE4"));
        setContentView(webView);

        WebSettings settings = webView.getSettings();
        settings.setJavaScriptEnabled(true);
        settings.setDomStorageEnabled(true);
        settings.setDatabaseEnabled(false);
        settings.setMediaPlaybackRequiresUserGesture(false);
        settings.setAllowFileAccess(false);
        settings.setAllowContentAccess(true);
        settings.setCacheMode(WebSettings.LOAD_NO_CACHE);
        settings.setMixedContentMode(WebSettings.MIXED_CONTENT_COMPATIBILITY_MODE);
        settings.setUserAgentString(settings.getUserAgentString() + " SiyuAndroidApp/2.0");

        webView.addJavascriptInterface(new SiyuAndroidBridge(this), "SiyuAndroidBridge");

        webView.setWebViewClient(new WebViewClient() {
            @Override
            public WebResourceResponse shouldInterceptRequest(WebView view, WebResourceRequest request) {
                Uri uri = request.getUrl();
                if (uri != null && "siyu2.app.local".equalsIgnoreCase(uri.getHost())) {
                    String path = uri.getPath();
                    if (path == null || path.isEmpty() || "/".equals(path)) {
                        path = "/index.html";
                    }
                    String assetPath = "www" + path;
                    try {
                        InputStream stream = getAssets().open(assetPath);
                        String mimeType = guessMimeType(assetPath);
                        return new WebResourceResponse(mimeType, "UTF-8", stream);
                    } catch (IOException ignored) {
                        return null;
                    }
                }
                return super.shouldInterceptRequest(view, request);
            }

            @Override
            public boolean shouldOverrideUrlLoading(WebView view, WebResourceRequest request) {
                Uri uri = request.getUrl();
                if (uri == null) return false;
                String scheme = uri.getScheme();
                if ("siyu2".equalsIgnoreCase(scheme)) {
                    dispatchDeepLinkToWeb(uri.toString());
                    return true;
                }
                if ("http".equalsIgnoreCase(scheme) || "https".equalsIgnoreCase(scheme)) {
                    if ("siyu2.app.local".equalsIgnoreCase(uri.getHost())) {
                        return false;
                    }
                    if ("siyu-whisper.github.io".equalsIgnoreCase(uri.getHost())) {
                        dispatchDeepLinkToWeb(uri.toString());
                        return true;
                    }
                }
                return false;
            }
        });

        webView.setWebChromeClient(new WebChromeClient() {
            @Override
            public void onPermissionRequest(final PermissionRequest request) {
                runOnUiThread(() -> handleWebRtcPermissionRequest(request));
            }

            @Override
            public boolean onShowFileChooser(
                    WebView webView,
                    ValueCallback<Uri[]> filePathCallback,
                    FileChooserParams fileChooserParams
            ) {
                if (pendingFilePathCallback != null) {
                    pendingFilePathCallback.onReceiveValue(null);
                }
                pendingFilePathCallback = filePathCallback;

                Intent intent = new Intent(Intent.ACTION_GET_CONTENT);
                intent.addCategory(Intent.CATEGORY_OPENABLE);
                String[] acceptTypes = fileChooserParams != null ? fileChooserParams.getAcceptTypes() : null;
                if (acceptTypes != null && acceptTypes.length > 0 && acceptTypes[0] != null && !acceptTypes[0].isEmpty()) {
                    intent.setType(acceptTypes[0]);
                } else {
                    intent.setType("*/*");
                }

                try {
                    startActivityForResult(Intent.createChooser(intent, "选择图片或视频"), REQ_FILE_CHOOSER);
                    return true;
                } catch (Exception e) {
                    pendingFilePathCallback = null;
                    return false;
                }
            }
        });

        String initialUrl = buildEntryUrlFromIntent(getIntent());
        webView.loadUrl(initialUrl);
    }

    @Override
    protected void onNewIntent(Intent intent) {
        super.onNewIntent(intent);
        setIntent(intent);
        if (intent != null && intent.getData() != null) {
            dispatchDeepLinkToWeb(intent.getData().toString());
        }
    }

    private void configureImmersiveStatusBar() {
        Window window = getWindow();
        if (window == null) return;
        window.clearFlags(WindowManager.LayoutParams.FLAG_TRANSLUCENT_STATUS);
        window.addFlags(WindowManager.LayoutParams.FLAG_DRAWS_SYSTEM_BAR_BACKGROUNDS);
        window.setStatusBarColor(Color.parseColor("#ECEAE4"));
        window.setNavigationBarColor(Color.parseColor("#ECEAE4"));
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.M) {
            View decor = window.getDecorView();
            decor.setSystemUiVisibility(View.SYSTEM_UI_FLAG_LIGHT_STATUS_BAR);
        }
    }

    public final class SiyuAndroidBridge {
        private final Context context;

        SiyuAndroidBridge(Context context) {
            this.context = context;
        }

        @JavascriptInterface
        public boolean copyText(String text) {
            try {
                ClipboardManager clipboard = (ClipboardManager) context.getSystemService(Context.CLIPBOARD_SERVICE);
                if (clipboard != null) {
                    ClipData clip = ClipData.newPlainText("Siyu2Invite", text);
                    clipboard.setPrimaryClip(clip);
                    return true;
                }
            } catch (Exception ignored) {
            }
            return false;
        }

        @JavascriptInterface
        public boolean setPrivacyScreenShield(final boolean enabled) {
            try {
                runOnUiThread(() -> {
                    Window window = getWindow();
                    if (window == null) return;
                    if (enabled) {
                        window.addFlags(WindowManager.LayoutParams.FLAG_SECURE);
                    } else {
                        window.clearFlags(WindowManager.LayoutParams.FLAG_SECURE);
                    }
                });
                return true;
            } catch (Exception ignored) {
                return false;
            }
        }

        @JavascriptInterface
        public String getAppVersion() {
            return "2.0.0";
        }
    }

    private String guessMimeType(String path) {
        String lower = path.toLowerCase();
        if (lower.endsWith(".html")) return "text/html";
        if (lower.endsWith(".js") || lower.endsWith(".mjs")) return "application/javascript";
        if (lower.endsWith(".css")) return "text/css";
        if (lower.endsWith(".svg")) return "image/svg+xml";
        if (lower.endsWith(".jpg") || lower.endsWith(".jpeg")) return "image/jpeg";
        if (lower.endsWith(".png")) return "image/png";
        if (lower.endsWith(".webp")) return "image/webp";
        if (lower.endsWith(".json") || lower.endsWith(".webmanifest")) return "application/json";
        if (lower.endsWith(".woff2")) return "font/woff2";
        return "application/octet-stream";
    }

    private String buildEntryUrlFromIntent(Intent intent) {
        if (intent != null && intent.getData() != null) {
            Uri data = intent.getData();
            String fragment = data.getFragment();
            if (fragment != null && fragment.contains("room=")) {
                return BASE_ENTRY_URL + "#" + fragment;
            }
            String queryRoom = data.getQueryParameter("room");
            if (queryRoom != null && !queryRoom.trim().isEmpty()) {
                return BASE_ENTRY_URL + "#room=" + queryRoom.trim();
            }
        }
        return BASE_ENTRY_URL;
    }

    private void dispatchDeepLinkToWeb(String rawUrl) {
        if (webView == null || rawUrl == null) return;
        String escaped = rawUrl.replace("\\", "\\\\").replace("'", "\\'");
        webView.evaluateJavascript(
                "(function(){ if(window.handleAndroidDeepLink){ window.handleAndroidDeepLink('" + escaped + "'); } })();",
                null
        );
    }

    private void handleWebRtcPermissionRequest(PermissionRequest request) {
        String[] resources = request.getResources();
        List<String> missingOsPerms = new ArrayList<>();

        for (String res : resources) {
            if (PermissionRequest.RESOURCE_AUDIO_CAPTURE.equals(res)) {
                if (checkSelfPermission(Manifest.permission.RECORD_AUDIO) != PackageManager.PERMISSION_GRANTED) {
                    missingOsPerms.add(Manifest.permission.RECORD_AUDIO);
                }
            } else if (PermissionRequest.RESOURCE_VIDEO_CAPTURE.equals(res)) {
                if (checkSelfPermission(Manifest.permission.CAMERA) != PackageManager.PERMISSION_GRANTED) {
                    missingOsPerms.add(Manifest.permission.CAMERA);
                }
            }
        }

        if (missingOsPerms.isEmpty()) {
            request.grant(resources);
        } else {
            pendingWebPermissionRequest = request;
            requestPermissions(missingOsPerms.toArray(new String[0]), REQ_WEBRTC_PERMISSIONS);
        }
    }

    @Override
    public void onRequestPermissionsResult(int requestCode, String[] permissions, int[] grantResults) {
        super.onRequestPermissionsResult(requestCode, permissions, grantResults);
        if (requestCode == REQ_WEBRTC_PERMISSIONS && pendingWebPermissionRequest != null) {
            PermissionRequest req = pendingWebPermissionRequest;
            pendingWebPermissionRequest = null;
            List<String> grantedWebResources = new ArrayList<>();
            for (String res : req.getResources()) {
                if (PermissionRequest.RESOURCE_AUDIO_CAPTURE.equals(res)
                        && checkSelfPermission(Manifest.permission.RECORD_AUDIO) == PackageManager.PERMISSION_GRANTED) {
                    grantedWebResources.add(res);
                } else if (PermissionRequest.RESOURCE_VIDEO_CAPTURE.equals(res)
                        && checkSelfPermission(Manifest.permission.CAMERA) == PackageManager.PERMISSION_GRANTED) {
                    grantedWebResources.add(res);
                }
            }
            if (!grantedWebResources.isEmpty()) {
                req.grant(grantedWebResources.toArray(new String[0]));
            } else {
                req.deny();
            }
        }
    }

    @Override
    protected void onActivityResult(int requestCode, int resultCode, Intent data) {
        super.onActivityResult(requestCode, resultCode, data);
        if (requestCode == REQ_FILE_CHOOSER) {
            if (pendingFilePathCallback == null) return;
            Uri[] results = null;
            if (resultCode == Activity.RESULT_OK && data != null) {
                if (data.getData() != null) {
                    results = new Uri[]{data.getData()};
                } else if (data.getClipData() != null && data.getClipData().getItemCount() > 0) {
                    results = new Uri[]{data.getClipData().getItemAt(0).getUri()};
                }
            }
            pendingFilePathCallback.onReceiveValue(results);
            pendingFilePathCallback = null;
        }
    }

    @Override
    public void onBackPressed() {
        if (webView == null) {
            super.onBackPressed();
            return;
        }
        webView.evaluateJavascript(
                "(typeof window.handleAndroidBackPress === 'function') ? Boolean(window.handleAndroidBackPress()) : false",
                new ValueCallback<String>() {
                    @Override
                    public void onReceiveValue(String value) {
                        if (!"true".equals(value)) {
                            MainActivity.super.onBackPressed();
                        }
                    }
                }
        );
    }

    @Override
    protected void onDestroy() {
        try {
            if (webView != null) {
                webView.loadUrl("about:blank");
                webView.clearHistory();
                webView.clearFormData();
                webView.clearCache(true);
                webView.removeAllViews();
                webView.destroy();
                webView = null;
            }
            WebStorage.getInstance().deleteAllData();
            CookieManager.getInstance().removeAllCookies(null);
            CookieManager.getInstance().flush();
        } catch (Exception ignored) {
        }
        super.onDestroy();
    }
}
