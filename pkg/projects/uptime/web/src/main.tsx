// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import React from 'react'
import ReactDOM from 'react-dom/client'
import App from './app.tsx'
import { markExpiredUserSignedOut } from './lib/session-flags'
import '@fontsource-variable/stix-two-text/index.css'
import '@fontsource-variable/source-sans-3/index.css'
import '@fontsource-variable/source-code-pro/index.css'
import './index.css'

markExpiredUserSignedOut()

ReactDOM.createRoot(document.getElementById('root')!).render(
    <React.StrictMode>
        <App/>
    </React.StrictMode>,
)
