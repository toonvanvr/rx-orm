import { firstValueFrom, Observable, take, toArray } from 'rxjs'

export async function collect$<T>(observable: Observable<T>, count: number) {
  return firstValueFrom(observable.pipe(take(count), toArray()))
}
