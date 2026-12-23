package com.pista.spark.sql.batch

import com.pista.spark.errors.PistaErrors
import com.pista.spark.sql.conf.{CoreConf, SubmitterConf}
import org.yaml.snakeyaml.{LoaderOptions, Yaml}
import org.yaml.snakeyaml.error.YAMLException
import org.yaml.snakeyaml.nodes.{MappingNode, Node, ScalarNode, SequenceNode, Tag}

import java.io.{File, IOException}
import java.nio.file.Files
import java.util.Locale
import scala.collection.JavaConverters._

private[batch] object PipelineYaml {
  import CoreConf.Pipeline._

  private val inputFields = Map(
    "sqlFile" -> SubmitterConf.SQL_FILE.key,
    "table" -> inputTable.key,
    "format" -> inputFormat.key,
    "path" -> inputPath.key,
    "schema" -> inputSchema.key,
    "filter" -> inputFilter.key,
    "columns" -> inputColumns.key,
    "materializePath" -> materializePath.key)

  private val outputFields = Map(
    "table" -> outputTable.key,
    "format" -> SubmitterConf.OUTPUT_FORMAT.key,
    "path" -> SubmitterConf.OUTPUT_PATH.key,
    "mode" -> SubmitterConf.OUTPUT_MODE.key,
    "columns" -> outputColumns.key,
    "partitionBy" -> SubmitterConf.OUTPUT_PARTITION_BY.key)

  private val connectorKeys = SubmitterConf.allEntries.iterator.map(_.key).toSet
  private val scalarTags = Set(Tag.STR, Tag.BOOL, Tag.INT, Tag.FLOAT, Tag.TIMESTAMP)

  def invalid(expected: String): IllegalArgumentException =
    PistaErrors.invalidConfigValueError(SubmitterConf.PIPELINE_CONFIG.key, "<set>", expected)

  def read(file: File): Map[String, String] = {
    val name = file.getName.toLowerCase(Locale.ROOT)
    if (!name.endsWith(".yaml") && !name.endsWith(".yml"))
      throw invalid("a file ending in .yaml or .yml")

    val options = new LoaderOptions
    options.setMaxAliasesForCollections(0)
    options.setNestingDepthLimit(20)
    val document = try {
      val reader = Files.newBufferedReader(file.toPath)
      try new Yaml(options).compose(reader)
      finally reader.close()
    } catch {
      case _: IOException => throw invalid("a readable UTF-8 YAML file")
      case _: YAMLException => throw invalid("one valid YAML document")
    }

    fields(document, "pipeline").flatMap {
      case ("input", value) =>
        section(value, "input", inputFields, Set("columns"), inputOptionsPrefix)
      case ("output", value) =>
        section(value, "output", outputFields, Set("columns", "partitionBy"),
          SubmitterConf.OUTPUT_OPTIONS_PREFIX)
      case ("params", value) =>
        fields(value, "params").flatMap { case (name, parameter) =>
          if (name.endsWith(SubmitterConf.PARAMS_TYPE_SUFFIX))
            throw invalid("parameter names without a .type suffix")
          val key = SubmitterConf.PARAMS_FULL_PREFIX + name
          parameter match {
            case _: MappingNode =>
              val typed = fields(parameter, "params")
              if (!typed.contains("value") || !typed.keySet.subsetOf(Set("value", "type")))
                throw invalid("parameter mappings with value and optional type")
              typed.map {
                case ("value", node) => key -> scalar(node, "params.value")
                case (_, node) => key.concat(SubmitterConf.PARAMS_TYPE_SUFFIX) ->
                  scalar(node, "params.type")
              }
            case _ => Map(key -> scalar(parameter, "params"))
          }
        }
      case ("transformation", value) =>
        val transformation = fields(value, "transformation")
        transformation.map {
          case ("processors", processors) =>
            SubmitterConf.PROCESSOR_CLASSES.key -> list(processors, "transformation.processors")
          case _ => throw invalid("transformation.processors as the supported transformation field")
        } ++ transformation.get("processors").map(_ => SubmitterConf.PROCESSOR_ENABLED.key -> "true")
      case _ => throw invalid("only input, output, params and transformation sections")
    }
  }

  private def section(
      node: Node,
      name: String,
      entries: Map[String, String],
      lists: Set[String],
      optionsPrefix: String): Map[String, String] =
    fields(node, name).flatMap {
      case ("options", value) =>
        fields(value, s"$name.options").map { case (key, option) =>
          (optionsPrefix + key) -> scalar(option, s"$name.options")
        }
      case (engine @ ("clickhouse" | "doris"), value) if name == "output" =>
        fields(value, s"output.$engine").map { case (key, setting) =>
          val fullKey = s"${SubmitterConf.PREFIX}$engine.$key"
          if (!connectorKeys.contains(fullKey))
            throw invalid(s"declared Pista settings under output.$engine")
          fullKey -> scalar(setting, s"output.$engine")
        }
      case (field, value) =>
        val key = entries.getOrElse(field, throw invalid(s"known fields under $name"))
        val path = s"$name.$field"
        Map(key -> (if (lists.contains(field)) list(value, path) else scalar(value, path)))
    }

  private def fields(node: Node, path: String): Map[String, Node] = node match {
    case mapping: MappingNode if mapping.getTag == Tag.MAP =>
      val entries = mapping.getValue.asScala.map { entry =>
        entry.getKeyNode match {
          case key: ScalarNode if key.getTag == Tag.STR && key.getValue.trim.nonEmpty =>
            key.getValue -> entry.getValueNode
          case _ => throw invalid(s"non-empty string keys under $path")
        }
      }
      val result = entries.toMap
      if (result.size != entries.size) throw invalid(s"unique keys under $path")
      result
    case _ => throw invalid(s"a mapping for $path")
  }

  private def list(node: Node, path: String): String = node match {
    case sequence: SequenceNode if sequence.getTag == Tag.SEQ && !sequence.getValue.isEmpty =>
      sequence.getValue.asScala.map { element =>
        val value = scalar(element, path)
        if (value.trim.isEmpty || value.contains(','))
          throw invalid(s"non-empty values without commas in $path")
        value
      }.mkString(",")
    case _ => throw invalid(s"a non-empty sequence for $path")
  }

  private def scalar(node: Node, path: String): String = node match {
    case value: ScalarNode if scalarTags.contains(value.getTag) => value.getValue
    case _ => throw invalid(s"a scalar value for $path")
  }
}
