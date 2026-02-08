import { describe, expect, it } from 'bun:test'
import { firstValueFrom } from 'rxjs'
import { nil } from '../constants/nil.js'
import { collect$ } from '../../utils/test.js'
import { RxAttribute } from './rx-attribute.class.js'

describe('RxAttribute', () => {
  it('rawValue$ starts as nil', async () => {
    const attr = new RxAttribute<number>()

    const value = await firstValueFrom(attr.rawValue$)

    expect(value).toBe(nil)
  })

  it('rawValue (sync) starts as nil', () => {
    const attr = new RxAttribute<number>()
    expect(attr.rawValue).toBe(nil)
  })

  it('value$ emits only after value is set', async () => {
    const attr = new RxAttribute<number>()

    const valuePromise = firstValueFrom(attr.value$)
    attr.value = 10

    await expect(valuePromise).resolves.toBe(10)
  })

  it('value (sync) starts as undefined', () => {
    const attr = new RxAttribute<number>()
    expect(attr.value).toBeUndefined()
  })

  it('value setter updates value (sync) and rawValue (sync)', () => {
    const attr = new RxAttribute<number>()
    attr.value = 10
    expect(attr.value).toBe(10)
    expect(attr.rawValue).toBe(10)
  })

  it('value setter emits on rawValue$ and value$', async () => {
    const attr = new RxAttribute<string>()

    const rawValuesPromise = collect$(attr.rawValue$, 2)
    const valuePromise = firstValueFrom(attr.value$)
    attr.value = 'a'

    await expect(rawValuesPromise).resolves.toEqual([nil, 'a'])
    await expect(valuePromise).resolves.toBe('a')
  })

  it('clear resets rawValue$ and isSet$', async () => {
    const attr = new RxAttribute<string>()

    const rawValuesPromise = collect$(attr.rawValue$, 3)
    const isSetPromise = collect$(attr.isSet$, 3)
    attr.value = 'x'
    attr.clear()

    await expect(rawValuesPromise).resolves.toEqual([nil, 'x', nil])
    await expect(isSetPromise).resolves.toEqual([false, true, false])
  })

  it('isSet$ reflects current set status', async () => {
    const attr = new RxAttribute<number>()

    const isSetPromise = collect$(attr.isSet$, 2)
    attr.value = 1

    await expect(isSetPromise).resolves.toEqual([false, true])
  })
})
