package com.mtzaquia.continuum

/** Stable insertion order. A duplicate ID keeps its position and takes the last item. */
class IdentifiedList<ID, Item>(
    items: Iterable<Item>,
    internal val id: (Item) -> ID,
) : AbstractList<Item>() {
    private val index = items.associateBy(id)
    private val ordered = index.values.toList()
    val ids: List<ID> get() = index.keys.toList()
    override val size get() = ordered.size
    override fun get(index: Int) = ordered[index]
    fun byId(id: ID): Item? = index[id]
    fun lookup(id: ID): Availability<Item> =
        if (id in index) Availability.Available(index.getValue(id)) else Availability.Unavailable

    fun appending(page: Iterable<Item>) = IdentifiedList(ordered + page, id)

    fun replacing(key: ID, item: Item): IdentifiedList<ID, Item> {
        if (key !in index) return this
        val destination = id(item)
        val collision = destination != key && destination in index
        val updated = buildList {
            for ((k, old) in index) {
                if (collision && k == key) continue
                add(if (k == key || k == destination) item else old)
            }
        }
        return IdentifiedList(updated, id)
    }
}

operator fun <ID, Item> Bucket<IdentifiedList<ID, Item>, *, *>.get(id: ID): Availability<Item> {
    val items = value as? Availability.Available ?: return Availability.Unavailable
    return items.value.lookup(id)
}
