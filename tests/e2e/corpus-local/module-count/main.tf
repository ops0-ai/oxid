module "m" {
  source = "./m"
  count  = 2
  index  = count.index
}
