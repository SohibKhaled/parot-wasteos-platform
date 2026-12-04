# PAROT WasteOS — Dedicated Native Android & iOS Driver App

Optional native mobile companion app built with **Capacitor 6** for clients who require **24/7 locked-screen background GPS**, Android Foreground Location Services, and iOS `UIBackgroundModes: location`.

> **Note:** Drivers can ALWAYS track live GPS for free directly from the main Web Platform (`/`) in Chrome/Safari while the screen is on. This native app add-on is for fleets needing continuous background GPS when the screen is locked or while switching to Waze/Google Maps/phone calls.

## Key Capabilities
- **1-Tap QR / 6-Char Code Pairing:** Pairs via `POST /api/driver/mobile-pair/verify` (generated from Admin -> Fleet & Drivers).
- **True Background GPS:** Uses `@capacitor-community/background-geolocation` (Android `FOREGROUND_SERVICE_LOCATION` + iOS `UIBackgroundModes: location`) with automatic fallback to Web Geolocation when previewed in a browser (`/driver-app`).
- **Offline Queue Resilience:** Buffers GPS points in `localStorage` when 4G drops and auto-flushes to `POST /api/driver/gps` upon reconnection.
- **Turn-by-Turn & One-Tap Stop Actions:** Displays next bin stop, bearing/distance, off-route alert, Mark Emptied, Skip Stop, Unload Tank, and 1-tap Google Maps / Waze navigation.
- **Bilingual AR (RTL) / EN UI.**

## Build Instructions (APK/AAB for Android & IPA for iOS)
```bash
cd driver-mobile-app
npm install
npx cap add android
npx cap add ios
# Copy the production manifests into the generated native projects:
cp android/AndroidManifest.xml android/app/src/main/AndroidManifest.xml
cp ios/Info.plist ios/App/App/Info.plist
npx cap sync
# Open in Android Studio or Xcode to sign & export APK / AAB / IPA:
npx cap open android
npx cap open ios
```
