import { Rx } from '../lib.js'
import { RxAttribute } from '../lib/rx/classes/rx-attribute.class.js'

const user = new Rx.Model({ attributes: { name: 'tooohoon' } })

// console.log(user.attributes)
user.values.name.subscribe(console.log)
user.attributes.name.setValue('Toon')
