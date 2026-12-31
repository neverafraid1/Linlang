import { useLayoutEffect, useRef, useState, type ChangeEvent } from 'react'
import { ImagePlus, Search, Trash2, Upload } from 'lucide-react'
import { api, remoteImageUrl, type ImageEntry, type RemoteImage } from '../../api'
import { itemImageUrl } from '../../lib/format'
import { cn } from '../../lib/utils'
import { invalidateViewCache } from '../../lib/viewCache'
import { useFeedback } from '../Feedback'
import SafeImage from '../SafeImage'
import { Button } from '../ui/button'
import { Pagination } from '../ui/primitives'
import { Select } from '../ui/select'
import { TabsContent } from '../ui/tabs'

function imageTypeLabel(type: string) {
  return ({ Primary: '主图', Backdrop: '背景图', Thumb: '缩略图', Logo: 'Logo', Banner: '横幅', Disc: '光盘图' } as Record<string, string>)[type] || type
}

interface ItemImageManagerProps {
  itemId: string
  initialImages: ImageEntry[]
  busy: boolean
  setImageBusy: (busy: boolean) => void
  onSaved: () => void
}

// The editor loads both tabs together and prevents closing or switching during writes.
export default function ItemImageManager({
  itemId, initialImages, busy, setImageBusy, onSaved,
}: ItemImageManagerProps) {
  const { toast } = useFeedback()
  const [images, setImages] = useState(initialImages)
  const [remoteImages, setRemoteImages] = useState<RemoteImage[]>([])
  const [imageType, setImageType] = useState('Primary')
  const [imgNonce, setImgNonce] = useState(() => Date.now())
  const mounted = useRef(false)
  const imageSeq = useRef(0)
  const imageRead = useRef<AbortController | null>(null)
  const [imagePage, setImagePage] = useState(0)

  useLayoutEffect(() => {
    mounted.current = true
    return () => {
      mounted.current = false
      imageSeq.current++
      imageRead.current?.abort()
    }
  }, [itemId])

  async function refreshImages() {
    if (!mounted.current || busy) return
    const seq = ++imageSeq.current
    const controller = new AbortController()
    imageRead.current = controller
    setImageBusy(true)
    try {
      const result = await api.getRemoteImages(itemId, imageType, controller.signal)
      if (!mounted.current || seq !== imageSeq.current) return
      setImagePage(0)
      setRemoteImages(result.Images || [])
      if (!result.Images?.length) toast.info('未找到远程图片')
    } catch (err) {
      if (mounted.current && seq === imageSeq.current) toast.exception(err, '读取远程图片失败')
    } finally {
      if (mounted.current && seq === imageSeq.current) setImageBusy(false)
    }
  }

  async function changeImage(action: () => Promise<void>, success: string) {
    if (!mounted.current || busy) return
    const seq = ++imageSeq.current
    let committed = false
    setImageBusy(true)
    try {
      await action()
      committed = true
      invalidateViewCache(['page:media:', 'page:home', 'page:collections', 'page:metadata:'])
      if (!mounted.current || seq !== imageSeq.current) return
      setImgNonce(Date.now())
      onSaved()
      const controller = new AbortController()
      imageRead.current = controller
      const refreshed = await api.getItemImages(itemId, controller.signal)
      if (!mounted.current || seq !== imageSeq.current) return
      setImages(refreshed)
      toast.success(success)
    } catch (err) {
      if (!mounted.current || seq !== imageSeq.current) return
      if (committed) {
        setImages([])
        toast.error(success + '，但图片列表刷新失败，请重新打开编辑器')
      } else toast.exception(err, '更新图片失败')
    } finally {
      if (mounted.current && seq === imageSeq.current) setImageBusy(false)
    }
  }

  function uploadImage(event: ChangeEvent<HTMLInputElement>) {
    const file = event.target.files?.[0]
    event.target.value = ''
    if (file) void changeImage(() => api.uploadItemImage(itemId, imageType, file), '图片已上传')
  }

  function deleteImage(entry: ImageEntry) {
    return changeImage(() => api.deleteItemImage(itemId, entry.ImageType, entry.ImageIndex), '图片已删除')
  }

  function applyRemote(image: RemoteImage) {
    return changeImage(
      () => api.downloadRemoteImage(itemId, image.Url, image.Type || imageType, image.ProviderName),
      '图片已应用',
    )
  }

  return (
    <TabsContent value="images" className="space-y-4">
      <div className="flex flex-wrap items-center gap-2">
        <div className="w-36">
          <Select
            value={imageType}
            onValueChange={nextType => {
              if (busy) return
              imageSeq.current++
              setImageType(nextType)
              setRemoteImages([])
            }}
            disabled={busy}
            options={['Primary', 'Backdrop', 'Thumb', 'Logo', 'Banner'].map(type => ({
              value: type,
              label: imageTypeLabel(type),
            }))}
          />
        </div>
        <label
          className={cn(
            'inline-flex h-9 items-center gap-1.5 rounded-lg border border-line-strong bg-subtle px-3 text-xs font-medium text-ink cursor-pointer hover:bg-muted-bg',
            busy && 'opacity-50 pointer-events-none',
          )}
        >
          <Upload className="h-3.5 w-3.5" />
          上传图片
          <input type="file" accept="image/*" hidden disabled={busy} onChange={uploadImage} />
        </label>
        <Button variant="secondary" size="sm" disabled={busy} onClick={() => void refreshImages()}>
          <Search className="h-3.5 w-3.5" />
          远程图片
        </Button>
      </div>

      <div className="grid grid-cols-2 sm:grid-cols-4 md:grid-cols-5 gap-3">
        {images
          .filter(entry => entry.ImageType === imageType)
          .map(entry => (
            <div key={`${entry.ImageType}-${entry.ImageIndex}`} className="rounded-xl border border-line bg-canvas/40 p-2 space-y-2">
              <SafeImage
                src={itemImageUrl(itemId, entry.ImageType, {
                  index: entry.ImageIndex ?? 0,
                  tag: String(imgNonce),
                })}
                alt={imageTypeLabel(entry.ImageType)}
                className="h-40 w-full rounded-lg object-cover"
                fallback={<div className="h-40 w-full rounded-lg bg-subtle" />}
              />
              <Button variant="danger-subtle" size="sm" className="w-full" disabled={busy} onClick={() => void deleteImage(entry)}>
                <Trash2 className="h-3.5 w-3.5" />
                删除
              </Button>
            </div>
          ))}
        {remoteImages.slice(imagePage * 4, imagePage * 4 + 4).map(image => (
          <div key={image.Url} className="rounded-xl border border-line bg-canvas/40 p-2 space-y-2">
            <SafeImage
              loading="lazy"
              src={remoteImageUrl(image.ThumbnailUrl || image.Url)}
              alt={imageTypeLabel(image.Type)}
              className="h-40 w-full rounded-lg object-cover"
              fallback={<div className="h-40 w-full rounded-lg bg-subtle" />}
            />
            <Button variant="secondary" size="sm" className="w-full" disabled={busy} onClick={() => void applyRemote(image)}>
              <ImagePlus className="h-3.5 w-3.5" />
              使用
            </Button>
          </div>
        ))}
      </div>
      <Pagination page={imagePage} totalPages={Math.ceil(remoteImages.length / 4)} onChange={setImagePage} disabled={busy} />
    </TabsContent>
  )
}
