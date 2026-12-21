# Keys are entered in the admin (no Railway needed)

All integration keys are now saved from the admin screens. They are stored on your server, never shown again after saving, and take effect immediately (no restart).

| What | Where in admin | What to paste |
|---|---|---|
| Cloudinary (pictures and videos) | General settings → top card | Cloud name, API Key, API Secret (or the one `cloudinary://...` line in the Cloud name box) |
| Brevo (email marketing) | Marketing → 1. Connect Brevo | API key (starts with `xkeysib-`) |
| Paystack, email (Resend), Telegram alerts | Settings & Payments / General settings (already there) | as before |

Keys set in Railway Variables still work as a backup; a key saved in the admin takes priority. You can remove a saved key from the same screen.

# Cloudinary details

## 1. Get your 3 keys
1. Sign in (or sign up free) at https://cloudinary.com
2. Open **Settings → API Keys**.
3. Copy: **Cloud name**, **API Key**, **API Secret**.

## 2. Paste them in the admin (General settings → Cloudinary card)
Paste into the three boxes and press **Save keys**. (Optional alternative: Railway Variables with these names:)

| Name (exactly) | Value |
|---|---|
| `CLOUDINARY_CLOUD_NAME` | your cloud name |
| `CLOUDINARY_API_KEY` | your API key |
| `CLOUDINARY_API_SECRET` | your API secret |

No quotes, no spaces. (Or add one variable `CLOUDINARY_URL` with the `cloudinary://...` value from the dashboard.)
Never paste the API Secret into the website, GitHub or a chat.

## 3. Upload the new files and redeploy
- `server.js` → replaces your server.js
- `public/index.html` → replaces your public/index.html
- `css-build/` → optional helper folder, keep it next to server.js

## 4. In the admin
Admin → **General settings** → top card "Image and video storage (Cloudinary)":
1. Press **Test connection** (should say it works).
2. Press **Move my old pictures and videos to Cloudinary** once. Files Railway already erased are listed so you can re-upload them.

## Notes
- Free Cloudinary plans limit file size (about 10 MB per image, 100 MB per video). Larger files show a clear error. The site already shrinks images before upload.
- Downloadable files (PDF/APK) still use the server disk.
- If you add NEW Tailwind classes to the page later, rebuild the stylesheet: `cd css-build && node build-css.js ../public/index.html ../server.js`

---

# Marketing (Brevo), social links and Growth Hub

## More social media
Admin → **General settings → Social links → Add another social media**. Type a name (Pinterest, LinkedIn, Snapchat, Telegram, Threads...) and the full https link. You can add up to 12. They show in the website footer and are sent to search engines.

## Brevo email marketing
1. Create a free account at https://brevo.com
2. **SMTP & API → API Keys → Generate a new API key**. Copy it.
3. Railway → Variables → add `BREVO_API_KEY` = your key.
4. In Brevo, **Senders, Domains & Dedicated IPs → Senders**: add and verify the email you send from.
5. Admin → **Marketing** → **Test connection**, choose your list, enter the sender, **Save**.
6. Press **Send my subscribers to Brevo** once. New website sign-ups are added automatically from then on.
7. Write an email (pick a ready template), send a test to yourself, then **Send to all subscribers**.
8. Now and then press **Update unsubscribes from Brevo** so anyone who unsubscribed is switched off on your website too.

## Growth Hub (Admin → Growth Hub)
- Checklist for Google Search Console, Analytics, Bing, Meta Pixel and domain check, TikTok Pixel, Pinterest. Paste each ID there.
- **Free shopping listings**: copy `https://YOUR-SITE/feed/google.xml` into Google Merchant Center and `https://YOUR-SITE/feed/meta.csv` into Facebook/Instagram Commerce Manager and TikTok Catalog (scheduled daily fetch).
- 30-day plan, search ideas for Nigeria, and "Check Google" rank buttons.
- Nobody can guarantee the number one spot. Rankings come from content, reviews, links and steady activity. The page shows you the steps.
