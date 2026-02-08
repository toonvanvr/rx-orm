import { Rx } from '../lib.js'
import { RxAttribute } from '../lib/rx/classes/rx-attribute.class.js'

const emptyUser = new Rx.Model<{ name: string; age?: number }>({})
console.log(
  'emptyUser keys before access',
  Reflect.ownKeys(emptyUser.attributes),
)
console.log(
  'emptyUser name is RxAttribute',
  emptyUser.attributes.name instanceof RxAttribute,
)
console.log(
  'emptyUser keys after access',
  Reflect.ownKeys(emptyUser.attributes),
)

const seededUser = new Rx.Model<{ name: string | undefined; age?: number }>({
  attributes: { name: 'Toon', age: 25 },
})
seededUser.rawValue$.subscribe((value) =>
  console.log('seededUser rawValue', value),
)
seededUser.values$.name.subscribe((value) =>
  console.log('seededUser name value', value),
)

seededUser.attributes.name.value = 'Toon Updated'
seededUser.values.name = undefined
seededUser.attributes.name.value = 'Final Name'

const existingAttribute = new RxAttribute<string>()
existingAttribute.value = 'Existing Name'

const attributedUser = new Rx.Model<{ name: string }>({})
attributedUser.attributes.name = existingAttribute
attributedUser.values$.name.subscribe((value) =>
  console.log('attributedUser name value', value),
)
attributedUser.attributes.name.isSet$.subscribe((value) =>
  console.log('attributedUser name isSet', value),
)
attributedUser.attributes.name.clear()
