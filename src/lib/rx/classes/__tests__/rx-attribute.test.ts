import { describe, expect, it } from 'bun:test'
import { firstValueFrom } from 'rxjs'
import { nil } from '../../constants/nil.js'
import { RxAttribute } from '../rx-attribute.class.js'
import { collect$ } from './rx-test-utils.js'

describe('RxAttribute', () => {
  it('rawValue starts as nil', async () => {
    const attr = new RxAttribute<number>()

    const value = await firstValueFrom(attr.rawValue)

    expect(value).toBe(nil)
  })

  it('value emits only after setValue', async () => {
    const attr = new RxAttribute<number>()

    const valuePromise = firstValueFrom(attr.value)
    attr.setValue(10)

    await expect(valuePromise).resolves.toBe(10)
  })

  it('setValue emits on rawValue and value', async () => {
    const attr = new RxAttribute<string>()

    const rawValuesPromise = collect$(attr.rawValue, 2)
    const valuePromise = firstValueFrom(attr.value)
    attr.setValue('a')

    await expect(rawValuesPromise).resolves.toEqual([nil, 'a'])
    await expect(valuePromise).resolves.toBe('a')
  })

  it('clear resets rawValue and isSet', async () => {
    const attr = new RxAttribute<string>()

    const rawValuesPromise = collect$(attr.rawValue, 3)
    const isSetPromise = collect$(attr.isSet, 3)
    attr.setValue('x')
    attr.clear()

    await expect(rawValuesPromise).resolves.toEqual([nil, 'x', nil])
    await expect(isSetPromise).resolves.toEqual([false, true, false])
  })

  it('isSet reflects current set status', async () => {
    const attr = new RxAttribute<number>()

    const isSetPromise = collect$(attr.isSet, 2)
    attr.setValue(1)

    await expect(isSetPromise).resolves.toEqual([false, true])
  })
})
