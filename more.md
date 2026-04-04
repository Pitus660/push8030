I want to able to expose the following from th web push standard

msg=     Message text (required)
title=   Notification title (defaults to device name)
ttl=     Seconds to queue (default 86400)
urgency= very-low|low|normal|high (default normal)
topic=   Dedup key, ≤32 chars (optional)
icon=    URL (optional)
url=     Click destination (optional, handled in service worker)
tag=     Browser-side dedup (optional)

I want an editor for each endpoint to prepoulate any of the fileds, configure if they can be overridden by the api call. configure how the api reqest works. Are those variables headers or POSTED data. is there auth. etc. The goal is to amke the service flexible so will work with any kind out outging webhook from any system without needing middlewar.  
