import { describe, expect, it } from 'bun:test'
import { firstValueFrom, of } from 'rxjs'
import { nil } from '../constants/nil.js'
import { RxAttribute } from './rx-attribute.class.js'
import { RxModel } from './rx-model.class.js'
import { collect$ } from '../../utils/test.js'

describe('RxModel', () => {
  it('attributes returns RxAttribute instances (lazy creation)', () => {
    const model = new RxModel<{ name: string }>()

    const attr1 = model.attributes.name
    const attr2 = model.attributes.name

    expect(attr1).toBeInstanceOf(RxAttribute)
    expect(attr1).toBe(attr2)
  })

  it('attributes setter accepts raw values', async () => {
    const model = new RxModel<{ age: number }>()

    Reflect.set(
      model.attributes as unknown as Record<string, unknown>,
      'age',
      42,
    )

    const value = await firstValueFrom(model.rawValues$.age)
    expect(value).toBe(42)
  })

  it('attributes setter accepts RxAttribute instances', () => {
    const model = new RxModel<{ age: number }>()
    const attr = new RxAttribute<number>()

    attr.value = 18
    model.attributes.age = attr

    expect(model.attributes.age).toBe(attr)
  })

  it('constructor seeds attributes from raw values', async () => {
    const model = new RxModel<{ a: number; b: string }>({
      attributes: { a: 1, b: 'x' },
    })

    expect(model.rawValues.a).toBe(1)
    expect(model.rawValues.b).toBe('x')
    await expect(firstValueFrom(model.rawValues$.a)).resolves.toBe(1)
    await expect(firstValueFrom(model.rawValues$.b)).resolves.toBe('x')
  })

  it('constructor rejects RxAttribute inputs (type-level)', () => {
    if (false) {
      new RxModel<{ a: number }>({
        // @ts-expect-error RxModelOptions should not accept RxAttribute inputs
        attributes: { a: new RxAttribute<number>() },
      })
    }
  })

  it('rawValues$ exposes per-attribute rawValue streams', async () => {
    const model = new RxModel<{ a: number }>()

    const rawValuesPromise = collect$(model.rawValues$.a, 2)
    model.attributes.a.value = 7

    await expect(rawValuesPromise).resolves.toEqual([nil, 7])
  })

  it('values$ exposes per-attribute value streams', async () => {
    const model = new RxModel<{ a: number }>()

    const valuePromise = firstValueFrom(model.values$.a)
    model.attributes.a.value = 7

    await expect(valuePromise).resolves.toBe(7)
  })

  it('values (sync) proxy setter writes to attribute', async () => {
    const model = new RxModel<{ a: number }>()

    const valuePromise = firstValueFrom(model.values$.a)
    model.values.a = 9

    await expect(valuePromise).resolves.toBe(9)
    await expect(firstValueFrom(model.rawValues$.a)).resolves.toBe(9)
    expect(model.values.a).toBe(9)
  })

  it('rawValue$ includes nil entries', async () => {
    const model = new RxModel<{ a: number; b: string }>()

    void model.attributes.b
    model.attributes.a.value = 1

    const rawValue = await firstValueFrom(model.rawValue$)

    expect(rawValue.a).toBe(1)
    expect(rawValue.b).toBeUndefined()
  })

  it('value$ omits nil entries', async () => {
    const model = new RxModel<{ a: number; b?: string }>()

    void model.attributes.b
    model.attributes.a.value = 1

    await expect(firstValueFrom(model.value$)).resolves.toEqual({ a: 1 })
  })

  it('value (sync) omits nil entries', () => {
    const model = new RxModel<{ a: number; b?: string }>()

    void model.attributes.b
    model.attributes.a.value = 1

    expect(model.value).toEqual({ a: 1 })
  })

  it('value setter clears omitted keys', async () => {
    const model = new RxModel<{ a: number; b?: string }>()

    const bValuesPromise = collect$(model.rawValues$.b!, 3)

    model.attributes.a.value = 1
    model.attributes.b!.value = 'x'
    model.value = { a: 2 }

    await expect(bValuesPromise).resolves.toEqual([nil, 'x', nil])
    await expect(firstValueFrom(model.value$)).resolves.toEqual({ a: 2 })
    expect(model.value).toEqual({ a: 2 })
  })

  it('cached properties are stable within a tick', () => {
    const model = new RxModel<{ a: number }>()

    expect(model.rawValues$).toBe(model.rawValues$)
    expect(model.values$).toBe(model.values$)
    expect(model.rawValue$).toBe(model.rawValue$)
    expect(model.value$).toBe(model.value$)

    expect(model.rawValues).toBe(model.rawValues)
    expect(model.values).toBe(model.values)
  })

  it('should not expose "schedule" in ownKeys when implicitly created (transient)', () => {
    type User = { id: number; name: string }
    const model = new RxModel<User>()

    // Pass attributes proxy to RxJS of()
    // This triggers the introspection that looks for 'schedule'
    of(model.attributes).subscribe()

    // It implicitly creates the attribute
    // But it should be transient, so not in ownKeys
    const keys = Reflect.ownKeys(model.attributes) as string[]
    expect(keys).not.toContain('schedule')
  })

  it('should include "schedule" in rawValue$ if explicitly set', async () => {
    const model = new RxModel<any>()
    // Explicitly set value, making it non-transient
    model.attributes.schedule!.value = 'foo'

    const rawValue = await firstValueFrom(model.rawValue$)
    expect(rawValue).toHaveProperty('schedule', 'foo')
  })

  it('should NOT include "schedule" in rawValue$ if implicitly accessed by RxJS', async () => {
    const model = new RxModel<any>()
    // Triggers 'schedule' access (implicit creation)
    of(model.attributes).subscribe()

    const rawValue = await firstValueFrom(model.rawValue$)
    expect(rawValue).not.toHaveProperty('schedule')
  })
})
