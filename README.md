# Shared Cockpit meeting point

Put it on Cloudflare from the browser, with nothing to install:

1. Unzip this folder.
2. On GitHub, create a new private repository named exactly `shared-cockpit-relay`. Choose **uploading an existing file**, drag in the files from this folder (not the zip), and commit.
3. In the Cloudflare dashboard, open **Workers & Pages**, **Create application**, **GitHub**, and choose the repository.
4. Leave the name as `shared-cockpit-relay` and the deploy command as `npx wrangler deploy`. Press **Save and Deploy**.
5. Open the Worker's `workers.dev` address. The page shows the text to paste into Shared Cockpit, under **Settings, Meeting point**.
