import { RxAttribute } from './rx-attribute.class.js'

export interface RxModelOptions<Attrs extends Record<PropertyKey, any>> {
  attributes: Partial<Attrs>
}
