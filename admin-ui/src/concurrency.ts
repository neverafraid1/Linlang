export async function mapSettledWithConcurrency<T, R>(
  values: readonly T[],
  concurrency: number,
  mapper: (value: T, index: number) => Promise<R>,
  canDispatch: () => boolean = () => true,
): Promise<PromiseSettledResult<R>[]> {
  // A cancelled batch returns only the dispatched prefix, after all its workers settle.
  const results: PromiseSettledResult<R>[] = []
  let nextIndex = 0
  const workerCount = Math.min(values.length, Math.max(1, Math.floor(concurrency)))

  await Promise.all(Array.from({ length: workerCount }, async () => {
    while (nextIndex < values.length && canDispatch()) {
      const index = nextIndex++
      try {
        results[index] = { status: 'fulfilled', value: await mapper(values[index], index) }
      } catch (reason) {
        results[index] = { status: 'rejected', reason }
      }
    }
  }))

  return results
}
