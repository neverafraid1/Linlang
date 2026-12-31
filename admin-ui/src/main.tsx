import { watchIdentity } from './api'
import { safeStorage } from './lib/storage'
import React from 'react'
import ReactDOM from 'react-dom/client'
import { BrowserRouter } from 'react-router'
import App from './App'
import { FeedbackProvider } from './components/Feedback'
import './index.css'

const savedTheme = safeStorage.getItem('theme') || 'dark'
document.documentElement.setAttribute('data-theme', savedTheme)

const root = ReactDOM.createRoot(document.getElementById('root')!)
window.addEventListener('linlang:session-ended', () => root.unmount(), { once: true })
watchIdentity()
root.render(
  <React.StrictMode>
    <BrowserRouter basename="/web">
      <FeedbackProvider>
        <App />
      </FeedbackProvider>
    </BrowserRouter>
  </React.StrictMode>,
)
