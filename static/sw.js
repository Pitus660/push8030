self.addEventListener('install', () => {
  console.log('[sw] install — skipping waiting');
  self.skipWaiting();
});
self.addEventListener('activate', e => {
  console.log('[sw] activate — claiming clients');
  e.waitUntil(self.clients.claim());
});

self.addEventListener('push', function (event) {
  console.log('[sw] push event received', event.data ? 'with data' : 'no data');

  let data = { title: 'Notification', body: '' };
  if (event.data) {
    try {
      data = event.data.json();
      console.log('[sw] parsed payload:', JSON.stringify(data));
    } catch (_) {
      data.body = event.data.text();
      console.log('[sw] payload as text:', data.body);
    }
  }

  const options = {
    body: data.body || '',
    data: { url: data.url || null },
  };

  if (data.icon)                                          options.icon      = data.icon;
  if (data.badge)                                         options.badge     = data.badge;
  if (data.image)                                         options.image     = data.image;
  if (data.tag)                                           options.tag       = data.tag;
  if (data.renotify)                                      options.renotify  = true;
  if (data.silent)                                        options.silent    = true;
  if (data.timestamp)                                     options.timestamp = data.timestamp;
  if (Array.isArray(data.vibrate))                        options.vibrate   = data.vibrate;
  if (Array.isArray(data.actions) && data.actions.length) options.actions   = data.actions;

  const title = data.title || 'Notification';
  console.log('[sw] showing notification:', title, options);

  event.waitUntil(
    self.registration.showNotification(title, options)
      .then(() => console.log('[sw] notification shown OK'))
      .catch(err => console.error('[sw] showNotification failed:', err))
  );
});

self.addEventListener('notificationclick', function (event) {
  console.log('[sw] notification clicked');
  event.notification.close();
  const url = event.notification.data && event.notification.data.url;
  if (url) {
    event.waitUntil(clients.openWindow(url));
  }
});
