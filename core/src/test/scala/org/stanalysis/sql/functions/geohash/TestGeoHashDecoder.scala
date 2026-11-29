package org.stanalysis.sql.functions.geohash

import org.stanalysis.common.geoFunc.GeoHashDecoder.InvalidGeoHashException
import org.stanalysis.sql.functions.FunctionsHelper
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import org.scalatest.prop.TableDrivenPropertyChecks

class TestGeoHashDecoder extends AnyFunSuite with Matchers with TableDrivenPropertyChecks with FunctionsHelper{
  for ((statement: String, geoHash: String, precision: Int, geometry: String) <- Fixtures.geometriesFromGeoHash) {
    test("it should decode " + statement) {
      Fixtures.decodeGeoHash(geoHash, precision) shouldBe wktReader.read(geometry)
    }
  }

  for ((statement: String, geoHash: String, precision: Int) <- Fixtures.invalidGeoHashes) {
    test("it should raise InvalidGeoHashException when " + statement) {
      an[InvalidGeoHashException] shouldBe thrownBy(Fixtures.decodeGeoHash(geoHash, precision))
    }
  }
}
