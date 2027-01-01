import { filenamePreview } from './previewLogic.js'

self.onmessage = ({ data }: MessageEvent<Parameters<typeof filenamePreview>>) => {
  try {
    self.postMessage(filenamePreview(...data))
  } catch (error) {
    self.postMessage({ error: error instanceof Error ? error.message : '文件名解析失败' })
  }
}
