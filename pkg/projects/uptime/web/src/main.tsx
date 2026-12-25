// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import React from 'react'
import ReactDOM from 'react-dom/client'
import App from './app.tsx'
import { markExpiredUserSignedOut } from './lib/session-flags'
import '@fontsource-variable/archivo/index.css'
import '@fontsource/ibm-plex-mono/400.css'
import '@fontsource/ibm-plex-mono/500.css'
import '@fontsource/ibm-plex-mono/600.css'
import '@fontsource/ibm-plex-mono/700.css'
import './index.css'

markExpiredUserSignedOut()

ReactDOM.createRoot(document.getElementById('root')!).render(
    <React.StrictMode>
        <App/>
    </React.StrictMode>,
)
